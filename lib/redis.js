// A small Redis pub/sub link, so room servers running on different instances can pass messages to each other.
// It speaks the Redis protocol directly over one connection for publishing and one for listening, and
// reconnects on its own. Works with redis:// and rediss:// (TLS) URLs, e.g. the REDIS_URL Vercel adds.
import net from 'node:net';
import tls from 'node:tls';

const CRLF = Buffer.from('\r\n');

function encode(args){
  const out = [Buffer.from('*' + args.length + '\r\n')];
  for (const a of args){
    const b = Buffer.isBuffer(a) ? a : Buffer.from(String(a));
    out.push(Buffer.from('$' + b.length + '\r\n'), b, CRLF);
  }
  return Buffer.concat(out);
}

// Reads one reply starting at `at`. Returns [value, next] or null when more bytes are needed.
function parse(buf, at){
  if (at >= buf.length) return null;
  const end = buf.indexOf(CRLF, at);
  if (end < 0) return null;
  const type = buf[at], line = buf.toString('utf8', at + 1, end);
  if (type === 43) return [line, end + 2];                              // +simple
  if (type === 45) return [new Error(line), end + 2];                   // -error
  if (type === 58) return [Number(line), end + 2];                      // :integer
  if (type === 36){                                                     // $bulk
    const n = Number(line);
    if (n < 0) return [null, end + 2];
    if (buf.length < end + 2 + n + 2) return null;
    return [buf.subarray(end + 2, end + 2 + n), end + 2 + n + 2];
  }
  if (type === 42){                                                     // *array
    const n = Number(line);
    if (n < 0) return [null, end + 2];
    const arr = []; let p = end + 2;
    for (let i = 0; i < n; i++){ const r = parse(buf, p); if (!r) return null; arr.push(r[0]); p = r[1]; }
    return [arr, p];
  }
  throw new Error('Unexpected Redis reply');
}

function link(url, {onReply, onReady, log}){
  const u = new URL(url);
  const secure = u.protocol === 'rediss:';
  const port = Number(u.port) || 6379;
  const user = decodeURIComponent(u.username || ''), pass = decodeURIComponent(u.password || '');
  const db = Number((u.pathname || '/').slice(1)) || 0;
  let sock = null, ready = false, closed = false, wait = 250, buf = Buffer.alloc(0);
  const queue = [];   // commands waiting for the connection
  function open(){
    if (closed) return;
    buf = Buffer.alloc(0); ready = false;
    sock = secure ? tls.connect({host:u.hostname, port, servername:u.hostname}) : net.connect({host:u.hostname, port});
    sock.setNoDelay(true); sock.setKeepAlive(true, 30000);
    sock.on(secure ? 'secureConnect' : 'connect', () => {
      wait = 250;
      const hello = [];
      if (pass) hello.push(encode(user ? ['AUTH', user, pass] : ['AUTH', pass]));
      if (db) hello.push(encode(['SELECT', db]));
      for (const h of hello) sock.write(h);
      ready = true;
      onReady && onReady(send);
      while (queue.length && ready) sock.write(queue.shift());
    });
    sock.on('data', d => {
      buf = buf.length ? Buffer.concat([buf, d]) : d;
      let at = 0;
      for (;;){
        let r;
        try { r = parse(buf, at); } catch (e){ log('redis: bad reply, reconnecting'); sock.destroy(); return; }
        if (!r) break;
        at = r[1];
        if (r[0] instanceof Error) log('redis: ' + r[0].message);
        else onReply && onReply(r[0]);
      }
      buf = at >= buf.length ? Buffer.alloc(0) : buf.subarray(at);
    });
    sock.on('error', e => log('redis: ' + e.message));
    sock.on('close', () => {
      ready = false;
      if (closed) return;
      setTimeout(open, wait); wait = Math.min(wait*2, 5000);
    });
  }
  function send(args){
    const b = encode(args);
    if (ready && sock) sock.write(b); else if (queue.length < 1000) queue.push(b);
  }
  open();
  return {send, close(){ closed = true; if (sock) sock.destroy(); }, get ready(){ return ready; }};
}

// onMessage(channel, payloadBuffer) is called for every message on a channel this bus has joined.
export function createBus(url, onMessage, log = () => {}){
  const channels = new Set();
  const pub = link(url, {log});
  const sub = link(url, {
    log,
    onReady: send => { if (channels.size) send(['SUBSCRIBE', ...channels]); },
    onReply: r => {
      if (!Array.isArray(r) || !r.length) return;
      const kind = Buffer.isBuffer(r[0]) ? r[0].toString() : String(r[0]);
      if (kind === 'message' && r.length === 3) onMessage(r[1].toString(), r[2]);
    },
  });
  const ping = setInterval(() => { pub.send(['PING']); sub.send(['PING']); }, 25000);
  if (ping.unref) ping.unref();
  return {
    publish(channel, payload){ pub.send(['PUBLISH', channel, payload]); },
    join(channel){ if (channels.has(channel)) return; channels.add(channel); sub.send(['SUBSCRIBE', channel]); },
    leave(channel){ if (!channels.delete(channel)) return; sub.send(['UNSUBSCRIBE', channel]); },
    get ready(){ return pub.ready && sub.ready; },
    close(){ clearInterval(ping); pub.close(); sub.close(); },
  };
}
