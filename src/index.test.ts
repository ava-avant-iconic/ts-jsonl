import {
  JsonlParser,
  JsonlSerializer,
  ValidationError,
  filterRows,
  mapRows,
  readJsonlFile,
  writeJsonlFile,
  parseJsonlString,
  serializeToJsonlString,
  createValidator,
} from './index';
import { Readable, Writable } from 'stream';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function toReadable(chunks: string[]): Readable {
  return Readable.from(chunks);
}

function collect<T>(stream: NodeJS.ReadableStream): Promise<T[]> {
  const items: T[] = [];
  return new Promise((resolve, reject) => {
    stream.on('data', (d: T) => items.push(d));
    stream.on('error', reject);
    stream.on('end', () => resolve(items));
  });
}

// ---------------------------------------------------------------------------
// JsonlParser
// ---------------------------------------------------------------------------

describe('JsonlParser', () => {
  test('parses simple JSONL', async () => {
    const input = '{"a":1}\n{"b":2}\n';
    const parser = new JsonlParser();
    toReadable([input]).pipe(parser);
    const rows = await collect(parser);
    expect(rows).toEqual([{ a: 1 }, { b: 2 }]);
  });

  test('handles chunks split across lines', async () => {
    const parser = new JsonlParser();
    toReadable(['{"a":', '1}\n{"b', '":2}\n']).pipe(parser);
    const rows = await collect(parser);
    expect(rows).toEqual([{ a: 1 }, { b: 2 }]);
  });

  test('skips blank lines by default', async () => {
    const input = '{"a":1}\n\n\n{"b":2}\n';
    const parser = new JsonlParser();
    toReadable([input]).pipe(parser);
    const rows = await collect(parser);
    expect(rows).toEqual([{ a: 1 }, { b: 2 }]);
  });

  test('includes blank-ish lines when skipBlanks=false', async () => {
    const input = '{"a":1}\n   \n{"b":2}\n';
    const parser = new JsonlParser({ skipBlanks: false });
    const errors: unknown[] = [];
    parser.on('parse-error', (e) => errors.push(e));
    toReadable([input]).pipe(parser);
    await collect(parser);
    // The whitespace-only line should trigger a parse error
    expect(errors.length).toBe(1);
  });

  test('emits parse-error for invalid JSON', async () => {
    const input = '{"a":1}\nBAD\n{"b":2}\n';
    const parser = new JsonlParser();
    const errors: unknown[] = [];
    parser.on('parse-error', (e) => errors.push(e));
    toReadable([input]).pipe(parser);
    const rows = await collect(parser);
    expect(rows).toEqual([{ a: 1 }, { b: 2 }]);
    expect(errors).toHaveLength(1);
    expect((errors[0] as { lineNumber: number }).lineNumber).toBe(2);
  });

  test('uses validator to narrow types', async () => {
    interface MyRow {
      id: number;
      name: string;
    }
    const validator = (raw: unknown): MyRow | ValidationError => {
      if (
        typeof raw === 'object' &&
        raw !== null &&
        'id' in raw &&
        'name' in raw
      ) {
        return raw as MyRow;
      }
      return new ValidationError('bad row', raw, -1);
    };
    const input = '{"id":1,"name":"Alice"}\n{"id":2,"name":"Bob"}\n';
    const parser = new JsonlParser<MyRow>({ validator });
    toReadable([input]).pipe(parser);
    const rows = await collect(parser);
    expect(rows).toEqual([
      { id: 1, name: 'Alice' },
      { id: 2, name: 'Bob' },
    ]);
  });

  test('emits validation-error for failed validator', async () => {
    const validator = (raw: unknown): number | ValidationError => {
      if (typeof raw === 'number') return raw;
      return new ValidationError('not a number', raw, -1);
    };
    const input = '42\n"hello"\n99\n';
    const parser = new JsonlParser<number>({ validator });
    const vErrors: ValidationError[] = [];
    parser.on('validation-error', (e: ValidationError) => vErrors.push(e));
    toReadable([input]).pipe(parser);
    const rows = await collect(parser);
    expect(rows).toEqual([42, 99]);
    expect(vErrors).toHaveLength(1);
    expect(vErrors[0].message).toContain('not a number');
  });

  test('flushes remaining tail without trailing newline', async () => {
    const input = '{"a":1}\n{"b":2}';
    const parser = new JsonlParser();
    toReadable([input]).pipe(parser);
    const rows = await collect(parser);
    expect(rows).toEqual([{ a: 1 }, { b: 2 }]);
  });

  test('handles empty input', async () => {
    const parser = new JsonlParser();
    toReadable(['']).pipe(parser);
    const rows = await collect(parser);
    expect(rows).toEqual([]);
  });

  test('handles Buffer input', async () => {
    const parser = new JsonlParser();
    const readable = Readable.from([Buffer.from('{"x":42}\n')]);
    readable.pipe(parser);
    const rows = await collect(parser);
    expect(rows).toEqual([{ x: 42 }]);
  });
});

// ---------------------------------------------------------------------------
// JsonlSerializer
// ---------------------------------------------------------------------------

describe('JsonlSerializer', () => {
  test('serializes objects to JSONL', async () => {
    const serializer = new JsonlSerializer();
    const readable = Readable.from([{ a: 1 }, { b: 2 }]);
    readable.pipe(serializer);
    const chunks: string[] = [];
    await new Promise<void>((resolve, reject) => {
      serializer.on('data', (c: Buffer) => chunks.push(c.toString()));
      serializer.on('error', reject);
      serializer.on('end', resolve);
    });
    expect(chunks.join('')).toBe('{"a":1}\n{"b":2}\n');
  });

  test('supports custom serialize function', async () => {
    const serializer = new JsonlSerializer<{ v: number }>({
      serialize: (row) => `v=${row.v}`,
    });
    const readable = Readable.from([{ v: 1 }]);
    readable.pipe(serializer);
    const chunks: string[] = [];
    await new Promise<void>((resolve, reject) => {
      serializer.on('data', (c: Buffer) => chunks.push(c.toString()));
      serializer.on('error', reject);
      serializer.on('end', resolve);
    });
    expect(chunks.join('')).toBe('v=1\n');
  });
});

// ---------------------------------------------------------------------------
// Pipeline helpers
// ---------------------------------------------------------------------------

describe('filterRows', () => {
  test('keeps rows matching predicate', async () => {
    const f = filterRows<{ n: number }>((row) => row.n > 2);
    const readable = Readable.from([{ n: 1 }, { n: 3 }, { n: 5 }]);
    readable.pipe(f);
    const rows = await collect(f);
    expect(rows).toEqual([{ n: 3 }, { n: 5 }]);
  });
});

describe('mapRows', () => {
  test('transforms rows', async () => {
    const m = mapRows<{ x: number }, number>((row) => row.x * 2);
    const readable = Readable.from([{ x: 1 }, { x: 2 }]);
    readable.pipe(m);
    const rows = await collect(m);
    expect(rows).toEqual([2, 4]);
  });
});

// ---------------------------------------------------------------------------
// Sync helpers
// ---------------------------------------------------------------------------

describe('parseJsonlString', () => {
  test('parses a JSONL string', () => {
    const rows = parseJsonlString('{"a":1}\n{"b":2}\n');
    expect(rows).toEqual([{ a: 1 }, { b: 2 }]);
  });

  test('with validator', () => {
    const rows = parseJsonlString<number>('42\n99\n', {
      validator: (r) => (typeof r === 'number' ? r : new ValidationError('x', r, -1)),
    });
    expect(rows).toEqual([42, 99]);
  });
});

describe('serializeToJsonlString', () => {
  test('serializes rows to JSONL string', () => {
    const out = serializeToJsonlString([{ a: 1 }, { b: 2 }]);
    expect(out).toBe('{"a":1}\n{"b":2}\n');
  });

  test('with custom serializer', () => {
    const out = serializeToJsonlString([{ v: 1 }], {
      serialize: (r) => JSON.stringify({ ...r, extra: true }),
    });
    expect(out).toBe('{"v":1,"extra":true}\n');
  });
});

// ---------------------------------------------------------------------------
// createValidator
// ---------------------------------------------------------------------------

describe('createValidator', () => {
  interface User {
    name: string;
  }
  const isUser = (v: unknown): v is User =>
    typeof v === 'object' && v !== null && 'name' in v;

  test('returns value for valid input', () => {
    const validate = createValidator(isUser);
    const result = validate({ name: 'Alice' });
    expect(result).toEqual({ name: 'Alice' });
  });

  test('returns ValidationError for invalid input', () => {
    const validate = createValidator(isUser, 'User');
    const result = validate({ age: 30 });
    expect(result).toBeInstanceOf(ValidationError);
    expect((result as ValidationError).message).toContain('User');
  });
});

// ---------------------------------------------------------------------------
// File helpers
// ---------------------------------------------------------------------------

describe('file helpers', () => {
  let tmpDir: string;
  let filePath: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'jsonl-test-'));
    filePath = path.join(tmpDir, 'test.jsonl');
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  test('writeJsonlFile + readJsonlFile roundtrip', async () => {
    const rows = [
      { id: 1, name: 'Alice' },
      { id: 2, name: 'Bob' },
    ];
    await writeJsonlFile(filePath, rows);
    const read = await readJsonlFile(filePath);
    expect(read).toEqual(rows);
  });

  test('readJsonlFile with validator', async () => {
    interface Row {
      x: number;
    }
    const rows = [{ x: 1 }, { x: 2 }];
    await writeJsonlFile(filePath, rows);

    const result = await readJsonlFile<Row>(filePath, {
      validator: (r) =>
        typeof r === 'object' && r !== null && 'x' in r
          ? (r as Row)
          : new ValidationError('bad', r, -1),
    });
    expect(result).toEqual([{ x: 1 }, { x: 2 }]);
  });

  test('writeJsonlFile with custom serializer', async () => {
    await writeJsonlFile(filePath, [{ v: 1 }], {
      serialize: (r) => JSON.stringify({ ...r, tagged: true }),
    });
    const content = fs.readFileSync(filePath, 'utf8');
    expect(content).toContain('tagged');
  });
});

// ---------------------------------------------------------------------------
// ValidationError
// ---------------------------------------------------------------------------

describe('ValidationError', () => {
  test('has correct properties', () => {
    const err = new ValidationError('oops', { bad: true }, 5);
    expect(err.name).toBe('ValidationError');
    expect(err.message).toBe('oops');
    expect(err.row).toEqual({ bad: true });
    expect(err.lineNumber).toBe(5);
  });
});
