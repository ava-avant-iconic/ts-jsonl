import {
  Transform,
  TransformCallback,
  Readable,
  Writable,
  PassThrough,
} from 'stream';

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/** A function that validates and narrows an unknown value to type T. */
export type Validator<T> = (raw: unknown) => T | ValidationError;

/** A function that transforms a parsed row of type T into type U. */
export type RowTransform<T, U> = (row: T, index: number) => U;

/** A predicate to filter rows. Return true to keep. */
export type RowPredicate<T> = (row: T, index: number) => boolean;

/** Options for creating a JsonlParser stream. */
export interface JsonlParserOptions<T> {
  /** Optional validator – parse without it for raw `unknown` rows. */
  validator?: Validator<T>;
  /** Skip blank lines (default: true). */
  skipBlanks?: boolean;
  /** Encoding for incoming chunks (default: 'utf8'). */
  encoding?: BufferEncoding;
}

/** Options for creating a JsonlSerializer stream. */
export interface JsonlSerializerOptions<T> {
  /** Custom serialize function (default: JSON.stringify). */
  serialize?: (row: T) => string;
}

/** Options for the readJsonlFile helper. */
export interface ReadJsonlOptions<T> extends JsonlParserOptions<T> {
  /** File encoding (default: 'utf8'). */
  encoding?: BufferEncoding;
}

// ---------------------------------------------------------------------------
// ValidationError
// ---------------------------------------------------------------------------

/**
 * Thrown / returned when a row fails validation.
 */
export class ValidationError extends Error {
  public readonly row: unknown;
  public readonly lineNumber: number;

  constructor(message: string, row: unknown, lineNumber: number) {
    super(message);
    this.name = 'ValidationError';
    this.row = row;
    this.lineNumber = lineNumber;
  }
}

// ---------------------------------------------------------------------------
// JsonlParser – streaming Transform that turns text / buffers into objects
// ---------------------------------------------------------------------------

/**
 * Streaming JSON Lines parser.  Pipe a readable stream into it and receive
 * parsed objects on the other side.
 *
 * ```ts
 * createReadStream('data.jsonl')
 *   .pipe(new JsonlParser({ validator: myValidator }))
 *   .on('data', (row) => console.log(row));
 * ```
 */
export class JsonlParser<T = unknown> extends Transform {
  private readonly validator?: Validator<T>;
  private readonly skipBlanks: boolean;
  private readonly encoding: BufferEncoding;
  private tail: string = '';
  private lineNumber: number = 0;

  constructor(opts?: JsonlParserOptions<T>) {
    super({ objectMode: true });
    this.validator = opts?.validator;
    this.skipBlanks = opts?.skipBlanks ?? true;
    this.encoding = opts?.encoding ?? 'utf8';
  }

  public _transform(
    chunk: Buffer | string,
    _encoding: string,
    cb: TransformCallback,
  ): void {
    const text =
      typeof chunk === 'string' ? chunk : chunk.toString(this.encoding);
    const lines = (this.tail + text).split('\n');
    // last element may be incomplete – keep it for next chunk
    this.tail = lines.pop() ?? '';

    for (const line of lines) {
      this.lineNumber++;
      const trimmed = line.trim();
      if (this.skipBlanks && trimmed.length === 0) continue;

      let parsed: unknown;
      try {
        parsed = JSON.parse(trimmed);
      } catch (err) {
        this.emit('parse-error', {
          error: err,
          line: trimmed,
          lineNumber: this.lineNumber,
        });
        continue;
      }

      if (this.validator) {
        const result = this.validator(parsed);
        if (result instanceof ValidationError) {
          this.emit('validation-error', result);
          continue;
        }
        this.push(result);
      } else {
        this.push(parsed as T);
      }
    }
    cb();
  }

  public _flush(cb: TransformCallback): void {
    if (this.tail.trim().length > 0) {
      this.lineNumber++;
      let parsed: unknown;
      try {
        parsed = JSON.parse(this.tail.trim());
      } catch (err) {
        this.emit('parse-error', {
          error: err,
          line: this.tail.trim(),
          lineNumber: this.lineNumber,
        });
        cb();
        return;
      }

      if (this.validator) {
        const result = this.validator(parsed);
        if (result instanceof ValidationError) {
          this.emit('validation-error', result);
        } else {
          this.push(result);
        }
      } else {
        this.push(parsed as T);
      }
    }
    cb();
  }
}

// ---------------------------------------------------------------------------
// JsonlSerializer – streaming Transform that turns objects into JSON Lines
// ---------------------------------------------------------------------------

/**
 * Streaming JSON Lines serializer.  Pipe object-mode readable into it and
 * receive newline-delimited JSON strings.
 *
 * ```ts
 * readable
 *   .pipe(new JsonlSerializer())
 *   .pipe(createWriteStream('out.jsonl'));
 * ```
 */
export class JsonlSerializer<T = unknown> extends Transform {
  private readonly serialize: (row: T) => string;

  constructor(opts?: JsonlSerializerOptions<T>) {
    super({ objectMode: true });
    this.serialize = opts?.serialize ?? ((row: T) => JSON.stringify(row));
  }

  public _transform(
    chunk: T,
    _encoding: string,
    cb: TransformCallback,
  ): void {
    try {
      this.push(this.serialize(chunk) + '\n');
    } catch (err) {
      cb(err as Error);
      return;
    }
    cb();
  }
}

// ---------------------------------------------------------------------------
// Pipeline helpers
// ---------------------------------------------------------------------------

/**
 * Create a filter Transform that keeps rows matching the predicate.
 */
export function filterRows<T>(
  predicate: RowPredicate<T>,
): Transform {
  const tx = new Transform({
    objectMode: true,
    transform(row: T, _enc: string, cb: TransformCallback) {
      try {
        const idx = (tx as unknown as { _idx: number })._idx ?? 0;
        if (predicate(row, idx)) this.push(row);
        (tx as unknown as { _idx: number })._idx = idx + 1;
      } catch (err) {
        cb(err as Error);
        return;
      }
      cb();
    },
  });
  return tx;
}

/**
 * Create a map Transform that converts each row using the supplied function.
 */
export function mapRows<T, U>(fn: RowTransform<T, U>): Transform {
  let idx = 0;
  return new Transform({
    objectMode: true,
    transform(row: T, _enc: string, cb: TransformCallback) {
      try {
        this.push(fn(row, idx++));
      } catch (err) {
        cb(err as Error);
        return;
      }
      cb();
    },
  });
}

// ---------------------------------------------------------------------------
// File helpers (async / streaming)
// ---------------------------------------------------------------------------

/**
 * Read a `.jsonl` file and return an array of typed rows.
 *
 * Uses streaming under the hood – safe for large files.
 */
export async function readJsonlFile<T = unknown>(
  filePath: string,
  opts?: ReadJsonlOptions<T>,
): Promise<T[]> {
  const fs = await import('fs');
  const rows: T[] = [];

  await new Promise<void>((resolve, reject) => {
    const stream = fs
      .createReadStream(filePath, { encoding: opts?.encoding ?? 'utf8' })
      .pipe(new JsonlParser<T>(opts));

    stream.on('data', (row: T) => rows.push(row));
    stream.on('error', reject);
    stream.on('end', resolve);
  });

  return rows;
}

/**
 * Write an array of rows to a `.jsonl` file.
 */
export async function writeJsonlFile<T = unknown>(
  filePath: string,
  rows: readonly T[],
  opts?: JsonlSerializerOptions<T> & { encoding?: BufferEncoding },
): Promise<void> {
  const fs = await import('fs');

  await new Promise<void>((resolve, reject) => {
    const serializer = new JsonlSerializer<T>(opts);
    const writer = fs.createWriteStream(filePath, {
      encoding: opts?.encoding ?? 'utf8',
    });

    serializer.pipe(writer);
    serializer.on('error', reject);
    writer.on('error', reject);
    writer.on('finish', resolve);

    for (const row of rows) {
      serializer.write(row);
    }
    serializer.end();
  });
}

/**
 * Parse a JSONL string synchronously (no streams).
 * Useful for tests or small payloads.
 */
export function parseJsonlString<T = unknown>(
  input: string,
  opts?: JsonlParserOptions<T>,
): T[] {
  const rows: T[] = [];
  const parser = new JsonlParser<T>(opts);

  parser.on('data', (row: T) => rows.push(row));

  // Feed the string directly
  parser.write(input);
  parser.end();

  return rows;
}

/**
 * Serialize an array of rows to a JSONL string synchronously.
 */
export function serializeToJsonlString<T = unknown>(
  rows: readonly T[],
  opts?: JsonlSerializerOptions<T>,
): string {
  const serialize = opts?.serialize ?? JSON.stringify;
  return rows.map((row) => serialize(row)).join('\n') + '\n';
}

/**
 * Create a simple validator from a type-guard function.
 * Returns the narrowed value or a ValidationError.
 */
export function createValidator<T>(
  guard: (value: unknown) => value is T,
  name = 'Row',
): Validator<T> {
  return (raw: unknown): T | ValidationError => {
    if (guard(raw)) return raw;
    return new ValidationError(
      `${name} failed validation: ${JSON.stringify(raw).slice(0, 200)}`,
      raw,
      -1,
    );
  };
}
