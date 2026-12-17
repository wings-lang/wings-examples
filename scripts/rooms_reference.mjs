import { createServer } from 'node:http';

const [roomCount, memberCount] = process.argv.slice(2).map(Number);
if (![1, 8].includes(roomCount) || ![1, 8, 32].includes(memberCount)) {
  throw new Error('Expected room and member counts from benchmark_rooms.py');
}
const rooms = new Map();
for (let id = 1; id <= roomCount; id++) {
  const users = new Map();
  for (let member = 7; member < 7 + memberCount; member++) users.set(member, true);
  rooms.set(id, { users, touched: false, roster: undefined });
}

const server = createServer((request, response) => {
  response.sendDate = false;
  response.setHeader('Content-Type', 'application/json');
  let body = '';
  request.on('data', chunk => {
    if (body.length + chunk.length > 4096) return request.destroy();
    body += chunk;
  });
  request.on('end', () => {
    let args;
    try {
      args = JSON.parse(body);
    } catch {
      return response.writeHead(400).end();
    }
    if (!Array.isArray(args) || args.length !== 0) return response.writeHead(400).end();
    const route = /^\/rooms\/(\d+)\/members$/.exec(request.url);
    const room = route && rooms.get(Number(route[1]));
    if (request.method !== 'POST' || !room) return response.writeHead(404).end();
    room.touched = true;
    room.roster ??= Array.from(room.users.keys());
    response.end(JSON.stringify({ reply: { int_list: room.roster } }) + '\n');
  });
});
server.listen(0, '127.0.0.1', () => {
  console.log(JSON.stringify({ listening: `http://127.0.0.1:${server.address().port}` }));
});
process.on('SIGTERM', () => server.close());
