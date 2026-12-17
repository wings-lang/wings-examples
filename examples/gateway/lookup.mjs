import { createReadStream } from 'node:fs';
import { createInterface } from 'node:readline';

const [file, requestId, operationId] = process.argv.slice(2);
if (!file || !requestId || process.argv.length > 5) {
  console.error('Usage: node lookup.mjs LOG REQUEST_ID | LOG SESSION_ID OPERATION_ID');
  process.exit(2);
}

const lines = createInterface({ input: createReadStream(file), crlfDelay: Infinity });
let found = false;
for await (const line of lines) {
  const record = JSON.parse(line);
  const matches = operationId === undefined
    ? record.request_id === requestId
    : record.app === 'agent' && record.session_id === requestId && record.operation_id === operationId;
  if (matches) {
    console.log(line);
    found = true;
  }
}
if (!found) process.exitCode = 1;
