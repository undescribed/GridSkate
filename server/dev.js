// Run the room server and the game on your own computer: `npm install`, then `npm run dev`,
// then open http://localhost:8787 (add ?room=test to jump into a room). PORT changes the port.
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import server from '../api/ws.js';

const root = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');
const types = {'.html':'text/html', '.mp3':'audio/mpeg', '.js':'text/javascript', '.json':'application/json'};
const status = server.listeners('request')[0];
server.removeAllListeners('request');
server.on('request', (req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/api/ws') return status(req, res);
  let file = decodeURIComponent(url.pathname === '/' ? '/Grid_Skate.html' : url.pathname);
  file = path.join(root, path.normalize(file).replace(/^(\.\.[/\\])+/, ''));
  if (!file.startsWith(root) || !fs.existsSync(file) || fs.statSync(file).isDirectory()){ res.writeHead(404); res.end('Not found'); return; }
  res.writeHead(200, {'content-type':types[path.extname(file)] || 'application/octet-stream'});
  fs.createReadStream(file).pipe(res);
});
const port = Number(process.env.PORT) || 8787;
server.listen(port, () => console.log('Grid Skate on http://localhost:' + port + ' (room server at /api/ws)'));
