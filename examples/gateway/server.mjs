import { randomUUID, timingSafeEqual } from 'node:crypto';
import { openSync, writeSync } from 'node:fs';
import { Agent, createServer, request as sendRequest } from 'node:http';

function port(name, fallback) {
  const value = process.env[name] ?? fallback;
  if (!/^\d{1,5}$/.test(value) || Number(value) > 65535 || (Number(value) === 0 && name !== 'WINGS_GATEWAY_PORT')) {
    throw new Error(`Invalid ${name}`);
  }
  return Number(value);
}

const token = process.env.WINGS_GATEWAY_TOKEN;
if (!/^[a-zA-Z0-9_-]{32,128}$/.test(token ?? '')) {
  throw new Error('Set WINGS_GATEWAY_TOKEN to 32-128 random URL-safe characters');
}
const authorization = Buffer.from(`Bearer ${token}`);
const listenPort = port('WINGS_GATEWAY_PORT', 8080);
const backends = {
  rooms: port('WINGS_ROOMS_PORT', 8081),
  agent: port('WINGS_AGENT_PORT', 8082),
};
const notes = `http://127.0.0.1:${port('WINGS_NOTES_PORT', 9000)}`;
const log = openSync(process.env.WINGS_ACCESS_LOG ?? 'access.jsonl', 'a', 0o600);
const profile = process.env.WINGS_GATEWAY_TIMING === '1';
let logWrites = 0;
let logTime = 0;
let upstreamReplies = 0;
let upstreamTime = 0;
const maxConnections = 128;
const upstreamPool = new Agent({ keepAlive: true, maxSockets: maxConnections, maxFreeSockets: 32 });
const maxReplyBytes = 1 << 20;
const decoder = new TextDecoder('utf-8', { fatal: true });

function route(method, path) {
  if (method === 'GET') {
    const probe = /^\/(rooms|agent)\/(healthz|readyz)$/.exec(path);
    if (probe) return { app: probe[1], handler: probe[2] };
  }
  if (method !== 'POST') return;
  if (path === '/rooms/create') return { app: 'rooms', handler: 'create' };
  if (path === '/agent/open') return { app: 'agent', handler: 'open' };
  const room = /^\/rooms\/([1-9]\d{0,18})\/(join|leave|members)$/.exec(path);
  if (room) return { app: 'rooms', room_id: room[1], handler: room[2] };
  const session = /^\/agent\/([1-9]\d{0,4})\/(create|read|update|delete|cancel_inflight|status|order|recovery|result)$/.exec(path);
  if (session) return { app: 'agent', session_id: session[1], handler: session[2] };
}

function rpcPath(target) {
  if (target.room_id) return `/rooms/${target.room_id}/${target.handler}`;
  if (target.session_id) return `/sessions/${target.session_id}/${target.handler}`;
  return `/${target.handler}`;
}

function argumentsBody(raw, target, record) {
  const text = decoder.decode(raw);
  const args = JSON.parse(text, (key, value, context) =>
    typeof value === 'number' && /^[1-9]\d{0,18}$/.test(context.source) ? BigInt(context.source) : value);
  if (!Array.isArray(args)) throw new Error('Expected an argument array');
  const first = typeof args[0] === 'bigint' ? String(args[0]) : undefined;
  if (target.handler === 'open') {
    if (args.length !== 1 || !first || args[0] > 65535n) throw new Error('Expected one session ID');
    record.session_id = first;
    return JSON.stringify([Number(first), notes, 2500]);
  }
  if (first) {
    if (target.app === 'rooms' && target.handler === 'create') record.room_id = first;
    if (target.app === 'agent' && ['create', 'read', 'update', 'delete', 'result'].includes(target.handler)) {
      record.operation_id = first;
    }
  }
  return raw;
}

function relay(request, response, target, record, body, reject) {
  const started = performance.now();
  const headers = { 'Content-Type': 'application/json', 'X-Request-ID': record.request_id };
  if (body !== undefined) headers['Content-Length'] = Buffer.byteLength(body);
  const upstream = sendRequest({
    agent: upstreamPool, host: '127.0.0.1', port: backends[target.app],
    path: rpcPath(target), method: request.method, headers,
  });
  const deadline = setTimeout(() => {
    if (!response.destroyed) reject(504, 'backend_timeout');
    upstream.destroy();
  }, 31000);
  const failed = () => {
    clearTimeout(deadline);
    if (!response.headersSent && !response.destroyed) reject(502, 'backend_unavailable');
  };
  upstream.once('error', failed);
  upstream.once('response', reply => {
    reply.once('error', failed);
    if ([301, 302, 303, 307, 308].includes(reply.statusCode) || Number(reply.headers['content-length']) > maxReplyBytes) {
      reply.destroy();
      return failed();
    }
    let size = 0;
    const chunks = [];
    reply.on('data', chunk => {
      size += chunk.length;
      if (size > maxReplyBytes) {
        reply.destroy();
        return failed();
      }
      chunks.push(chunk);
    });
    reply.once('end', () => {
      clearTimeout(deadline);
      if (!reply.complete) return failed();
      if (response.headersSent || response.destroyed) return;
      record.upstream_ms = Math.round((performance.now() - started) * 1000) / 1000;
      if (profile) {
        upstreamReplies++;
        upstreamTime += record.upstream_ms;
      }
      response.statusCode = reply.statusCode;
      response.end(chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, size));
    });
  });
  upstream.end(body);
}

async function forward(request, response, record) {
  const reject = (status, error) => {
    response.writeHead(status, { Connection: 'close' });
    response.end(JSON.stringify({ error }));
  };
  const supplied = Buffer.from(request.headers.authorization ?? '');
  if (supplied.length !== authorization.length || !timingSafeEqual(supplied, authorization)) {
    return reject(401, 'unauthorized');
  }
  if (request.headers.origin !== undefined) return reject(403, 'origin_not_allowed');
  const target = route(request.method, request.url);
  if (!target) return reject(404, 'not_found');
  Object.assign(record, target);
  const length = Number(request.headers['content-length'] ?? 0);
  if (request.headers['transfer-encoding'] || (request.method === 'GET' && length)) {
    return reject(400, 'invalid_framing');
  }
  let body;
  if (request.method === 'POST') {
    if (!/^application\/json\s*(;|$)/i.test(request.headers['content-type'] ?? '')) {
      return reject(415, 'expected_json');
    }
    if (!length) return reject(400, 'missing_body');
    if (length > 4096) return reject(413, 'body_too_large');
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    try {
      body = argumentsBody(chunks.length === 1 ? chunks[0] : Buffer.concat(chunks), target, record);
    } catch {
      return reject(400, 'invalid_arguments');
    }
  }
  relay(request, response, target, record, body, reject);
}

const server = createServer({ requestTimeout: 10000, headersTimeout: 5000, maxHeaderSize: 8192 }, (request, response) => {
  const started = performance.now();
  const record = { time: new Date().toISOString(), request_id: randomUUID(), method: request.method };
  response.setHeader('X-Request-ID', record.request_id);
  response.setHeader('Content-Type', 'application/json');
  response.setHeader('Cache-Control', 'no-store');
  response.once('close', () => {
    record.status = response.writableFinished ? response.statusCode : 499;
    record.duration_ms = Math.round((performance.now() - started) * 1000) / 1000;
    const line = JSON.stringify(record) + '\n';
    const beforeWrite = profile ? performance.now() : 0;
    writeSync(log, line);
    if (profile) {
      logTime += performance.now() - beforeWrite;
      logWrites++;
    }
  });
  forward(request, response, record).catch(() => response.destroy());
});
server.maxConnections = maxConnections;
if (profile) server.once('close', () => {
  console.log(JSON.stringify({ log_writes: logWrites, log_write_ms: logTime,
    upstream_replies: upstreamReplies, upstream_ms: upstreamTime }));
});
server.listen(listenPort, '127.0.0.1', () => {
  console.log(JSON.stringify({ listening: `http://127.0.0.1:${server.address().port}` }));
});
for (const signal of ['SIGINT', 'SIGTERM']) process.on(signal, () => server.close());
