# ts-jsonl

Type-safe JSON Lines (`.jsonl` / NDJSON) streaming parser, serializer, and transform pipeline for Node.js.

## Features

- 🚀 **Streaming** — parse and serialize via Node.js streams (low memory footprint)
- ✅ **Validation** — type-safe row validators with `Validator<T>` or `createValidator()`
- 🔧 **Pipeline helpers** — `filterRows()` and `mapRows()` transforms
- 📁 **File helpers** — `readJsonlFile()` / `writeJsonlFile()` async utilities
- ⚡ **Sync helpers** — `parseJsonlString()` / `serializeToJsonlString()` for small payloads
- 💪 **Strict TypeScript** — full type inference, strict mode enabled

## Install

```bash
npm install ts-jsonl
```

## Usage

### Streaming parser

```ts
import { JsonlParser } from 'ts-jsonl';
import { createReadStream } from 'fs';

createReadStream('data.jsonl')
  .pipe(new JsonlParser())
  .on('data', (row) => console.log(row));
```

### With validation

```ts
import { JsonlParser, createValidator } from 'ts-jsonl';

interface User {
  id: number;
  name: string;
}

const isUser = (v: unknown): v is User =>
  typeof v === 'object' && v !== null && 'id' in v && 'name' in v;

const parser = new JsonlParser<User>({
  validator: createValidator(isUser, 'User'),
});

parser.on('data', (user: User) => console.log(user.name));
parser.on('validation-error', (err) => console.error(err.message));
```

### Transform pipeline

```ts
import { JsonlParser, filterRows, mapRows, JsonlSerializer } from 'ts-jsonl';
import { createReadStream, createWriteStream } from 'fs';

createReadStream('input.jsonl')
  .pipe(new JsonlParser())
  .pipe(filterRows((row: any) => row.active))
  .pipe(mapRows((row: any) => ({ ...row, processed: true })))
  .pipe(new JsonlSerializer())
  .pipe(createWriteStream('output.jsonl'));
```

### File helpers

```ts
import { readJsonlFile, writeJsonlFile } from 'ts-jsonl';

const rows = await readJsonlFile<User>('users.jsonl');
rows.push({ id: 3, name: 'Charlie' });
await writeJsonlFile('users.jsonl', rows);
```

### Sync helpers

```ts
import { parseJsonlString, serializeToJsonlString } from 'ts-jsonl';

const rows = parseJsonlString('{"a":1}\n{"b":2}\n');
const jsonl = serializeToJsonlString([{ x: 1 }, { x: 2 }]);
```

## API

| Export | Description |
|---|---|
| `JsonlParser<T>` | Streaming Transform: text → typed objects |
| `JsonlSerializer<T>` | Streaming Transform: objects → JSON Lines text |
| `filterRows<T>(predicate)` | Transform stream that filters rows |
| `mapRows<T, U>(fn)` | Transform stream that maps rows |
| `readJsonlFile<T>(path, opts?)` | Async file reader (streaming internally) |
| `writeJsonlFile<T>(path, rows, opts?)` | Async file writer |
| `parseJsonlString<T>(input, opts?)` | Sync string parser |
| `serializeToJsonlString<T>(rows, opts?)` | Sync string serializer |
| `createValidator<T>(guard, name?)` | Build a `Validator<T>` from a type guard |
| `ValidationError` | Error class for validation failures |

## License

MIT
