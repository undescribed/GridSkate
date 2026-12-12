// The Grid Skate room server, served at /api/ws. Players connect with a WebSocket; a plain request
// gets a short status line (handy for checking a deploy). Set REDIS_URL so rooms work across instances.
import http from 'node:http';
import { WebSocketServer } from 'ws';
import { createRooms } from '../lib/rooms.js';

const rooms = createRooms({redisUrl:process.env.REDIS_URL || process.env.KV_URL || '', log:m => console.log(m)});

const server = http.createServer((req, res) => {
  res.writeHead(200, {'content-type':'application/json', 'cache-control':'no-store'});
  res.end(JSON.stringify(rooms.status()));
});
const wss = new WebSocketServer({server, maxPayload:8192, perMessageDeflate:false});
wss.on('connection', ws => rooms.accept(ws));

export default server;
