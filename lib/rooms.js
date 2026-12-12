// Grid Skate rooms: up to 10 skaters per room, joined by link. The server relays what each game sends:
// where each skater is (binary frames, about 15 a second), how they look, their name, chat and tricks.
// It checks and trims everything first. With a Redis URL, servers on different instances share rooms
// through Redis pub/sub; without one, a room only spans the players connected to the same instance.
import { randomBytes } from 'node:crypto';
import { createBus } from './redis.js';

export const PROTO = 1;          // bump when the messages change; older pages are asked to refresh
export const MAX_PLAYERS = 10;
export const FRAME_BYTES = 184;  // one pose frame: 46 float32s, the first 4 bytes carry the sender's id

const ROOM_RE = /^[a-z0-9]{3,12}$/;
const COLOR_RE = /^#[0-9a-f]{6}$/i;
const WORD_RE = /^[a-z]{1,12}$/;
const LOOK_COLORS = ['skin', 'hairColor', 'hatColor', 'topColor', 'pantsColor', 'shoeColor', 'soleColor', 'deckA', 'deckB', 'grip', 'trucks', 'wheels'];
const LOOK_WORDS = ['build', 'hair', 'hat', 'top', 'pants', 'deck'];
const HEARTBEAT_MS = 2000, REMOTE_TTL_MS = 7000;

// text people type: no control or invisible formatting characters, spaces squeezed, length capped
export function cleanText(v, max){
  if (typeof v !== 'string') return '';
  return v.normalize('NFC').replace(/\s+/g, ' ').replace(/[\u0000-\u001f\u007f-\u009f​-‏‪-‮⁠-⁯﻿]/g, '')
    .replace(/ +/g, ' ').trim().slice(0, max).trim();
}
export function cleanName(v){ return cleanText(v, 16) || 'Skater'; }
export function cleanLook(v){
  const out = {};
  if (!v || typeof v !== 'object') return out;
  for (const k of LOOK_COLORS) if (typeof v[k] === 'string' && COLOR_RE.test(v[k])) out[k] = v[k].toLowerCase();
  for (const k of LOOK_WORDS) if (typeof v[k] === 'string' && WORD_RE.test(v[k])) out[k] = v[k];
  return out;
}

// a token bucket: `rate` per second, bursts up to `burst`
function bucket(rate, burst){
  let tokens = burst, at = Date.now();
  return () => {
    const now = Date.now(); tokens = Math.min(burst, tokens + (now - at)/1000*rate); at = now;
    if (tokens < 1) return false;
    tokens -= 1; return true;
  };
}

export function createRooms({redisUrl = '', log = () => {}} = {}){
  const inst = randomBytes(6).toString('hex');   // this instance, so it can ignore its own Redis messages
  const rooms = new Map();                       // code -> {code, local: Map(id -> client), remote: Map(inst -> {at, players: Map})}
  let bus = null;
  if (redisUrl){
    try { bus = createBus(redisUrl, onBus, log); } catch (e){ log('redis: ' + e.message); bus = null; }
  }
  const channel = code => 'gridskate:room:' + code;
  const info = c => ({id:c.id, c:c.conn, name:c.name, look:c.look, col:c.col});

  function getRoom(code){
    let r = rooms.get(code);
    if (r) return r;
    r = {code, local:new Map(), remote:new Map(), ready:null};
    rooms.set(code, r);
    if (bus){
      bus.join(channel(code));
      publish(r, {t:'_who'});
      // give the other instances a moment to say who is already here, so the player cap holds across them
      r.ready = new Promise(res => setTimeout(res, 300));
    }
    return r;
  }
  function dropRoomIfEmpty(r){
    if (r.local.size) return;
    rooms.delete(r.code);
    if (bus) bus.leave(channel(r.code));
  }
  function remoteIds(r){
    const now = Date.now(), ids = new Map();
    for (const e of r.remote.values()) if (now - e.at < REMOTE_TTL_MS) for (const [id, p] of e.players) ids.set(id, p);
    return ids;
  }
  function everyone(r){
    const all = remoteIds(r);
    for (const c of r.local.values()) all.set(c.id, info(c));
    return all;
  }

  // ---- sending ----
  function sendJson(ws, m){ if (ws.readyState === 1) ws.send(JSON.stringify(m)); }
  function toLocals(r, m, exceptId){
    const text = typeof m === 'string' ? m : JSON.stringify(m);
    for (const c of r.local.values()) if (c.id !== exceptId && c.ws.readyState === 1) c.ws.send(text);
  }
  function framesToLocals(r, frame, exceptId){
    for (const c of r.local.values()) if (c.id !== exceptId && c.ws.readyState === 1 && c.ws.bufferedAmount < 256*1024) c.ws.send(frame, {binary:true});
  }
  function publish(r, m){
    if (!bus) return;
    bus.publish(channel(r.code), Buffer.concat([Buffer.from('j' + inst), Buffer.from(JSON.stringify(m))]));
  }
  function publishFrame(r, frame){
    if (!bus) return;
    bus.publish(channel(r.code), Buffer.concat([Buffer.from('f' + inst), frame]));
  }
  function event(r, m, exceptId){ toLocals(r, m, exceptId); publish(r, m); }

  // ---- messages from the other instances ----
  function onBus(ch, payload){
    const code = ch.slice('gridskate:room:'.length), r = rooms.get(code);
    if (!r || payload.length < 13) return;
    const kind = String.fromCharCode(payload[0]), from = payload.toString('latin1', 1, 13);
    if (from === inst) return;
    const body = payload.subarray(13);
    if (kind === 'f'){
      if (body.length === FRAME_BYTES) framesToLocals(r, body, body.readUInt32LE(0));
      return;
    }
    let m; try { m = JSON.parse(body.toString()); } catch (e){ return; }
    const e = r.remote.get(from) || {at:Date.now(), players:new Map()};
    r.remote.set(from, e);
    switch (m.t){
      case '_who': heartbeat(r); break;
      case '_hb': {
        const before = remoteIds(r);
        e.at = Date.now(); e.players = new Map((m.players || []).map(p => [p.id, p]));
        const after = remoteIds(r);
        for (const [id, p] of after) if (!before.has(id) && !r.local.has(id)) toLocals(r, {t:'join', p});
        for (const [id, p] of before) if (!after.has(id) && !r.local.has(id)) toLocals(r, {t:'leave', id, c:p.c});
        break;
      }
      case 'join': e.at = Date.now(); e.players.set(m.p.id, m.p); toLocals(r, m, m.p.id); break;
      case 'leave': { const p = e.players.get(m.id); if (p && p.c === m.c) e.players.delete(m.id); toLocals(r, m, m.id); break; }
      case 'look': case 'name': case 'col': {
        const p = e.players.get(m.id); if (p){ if (m.t === 'col') p.col = m.on; else p[m.t] = m[m.t]; }
        toLocals(r, m, m.id); break;
      }
      case 'chat': case 'trick': toLocals(r, m, m.id); break;
    }
  }
  function heartbeat(r){ if (r.local.size) publish(r, {t:'_hb', players:[...r.local.values()].map(info)}); }
  const beat = setInterval(() => {
    for (const r of rooms.values()){
      heartbeat(r);
      // an instance that went quiet: its players have left
      const now = Date.now();
      for (const [from, e] of r.remote) if (now - e.at > REMOTE_TTL_MS){
        r.remote.delete(from);
        const still = remoteIds(r);
        for (const [id, p] of e.players) if (!still.has(id) && !r.local.has(id)) toLocals(r, {t:'leave', id, c:p.c});
      }
    }
  }, HEARTBEAT_MS);
  if (beat.unref) beat.unref();

  // ---- one player's connection ----
  let conns = 0;
  function accept(ws){
    const c = {ws, id:0, conn:++conns + '.' + inst.slice(0, 4), room:null, name:'', look:{}, col:true, alive:true,
      chatOk:bucket(1, 5), trickOk:bucket(2, 4), frameOk:bucket(40, 60), replaced:false};
    const helloTimer = setTimeout(() => { if (!c.room) ws.close(4001, 'no hello'); }, 10000);
    ws.on('pong', () => { c.alive = true; });
    ws.on('message', (data, isBinary) => {
      if (isBinary){
        if (!c.room || data.length !== FRAME_BYTES || !c.frameOk()) return;
        const frame = Buffer.from(data); frame.writeUInt32LE(c.id, 0);
        framesToLocals(c.room, frame, c.id); publishFrame(c.room, frame);
        return;
      }
      if (data.length > 4096) return;
      let m; try { m = JSON.parse(data.toString()); } catch (e){ return; }
      if (!m || typeof m !== 'object') return;
      if (!c.room){ if (m.t === 'hello') hello(c, m).catch(e => { log('hello: ' + e.message); ws.close(1011); }); return; }
      const r = c.room;
      switch (m.t){
        case 'look': c.look = cleanLook(m.look); event(r, {t:'look', id:c.id, look:c.look}, c.id); break;
        case 'name': c.name = cleanName(m.name); event(r, {t:'name', id:c.id, name:c.name}, c.id); break;
        case 'col': c.col = !!m.on; event(r, {t:'col', id:c.id, on:c.col}, c.id); break;
        case 'chat': {
          const text = cleanText(m.text, 200);
          if (!text) break;
          if (!c.chatOk()){ sendJson(ws, {t:'slow'}); break; }
          event(r, {t:'chat', id:c.id, name:c.name, text}, c.id); break;
        }
        case 'trick': {
          const text = cleanText(m.text, 80);
          if (text && c.trickOk()) event(r, {t:'trick', id:c.id, text}, c.id);
          break;
        }
        case 'ping': sendJson(ws, {t:'pong', at:m.at}); break;
      }
    });
    ws.on('close', () => {
      clearTimeout(helloTimer);
      const r = c.room; if (!r) return;
      if (r.local.get(c.id) === c){
        r.local.delete(c.id);
        if (!c.replaced) event(r, {t:'leave', id:c.id, c:c.conn}, c.id);
      }
      dropRoomIfEmpty(r);
    });
    ws.on('error', () => {});
  }

  async function hello(c, m){
    const ws = c.ws;
    if (m.v !== PROTO){ sendJson(ws, {t:'old', v:PROTO}); ws.close(4002, 'old version'); return; }
    const code = typeof m.room === 'string' ? m.room.toLowerCase() : '';
    const id = Number(m.id);
    if (!ROOM_RE.test(code) || !Number.isInteger(id) || id < 1 || id > 0xffffffff){ sendJson(ws, {t:'bad'}); ws.close(4003, 'bad hello'); return; }
    c.claimed = true;
    const r = getRoom(code);
    if (r.ready) await r.ready;
    if (ws.readyState !== 1){ dropRoomIfEmpty(r); return; }
    const all = everyone(r);
    if (!all.has(id) && all.size >= MAX_PLAYERS){ sendJson(ws, {t:'full', max:MAX_PLAYERS}); ws.close(4004, 'room full'); dropRoomIfEmpty(r); return; }
    // the same player reconnecting before their old connection closed: the new one takes over quietly
    const old = r.local.get(id);
    if (old){ old.replaced = true; r.local.delete(id); try { old.ws.close(4005, 'replaced'); } catch (e) {} }
    Object.assign(c, {id, room:r, name:cleanName(m.name), look:cleanLook(m.look), col:m.col !== false});
    r.local.set(id, c);
    const others = [...everyone(r).values()].filter(p => p.id !== id);
    sendJson(ws, {t:'welcome', v:PROTO, you:id, room:code, max:MAX_PLAYERS, players:others});
    event(r, {t:'join', p:info(c)}, id);
  }

  // drop connections that stopped answering
  const sweep = setInterval(() => {
    for (const r of rooms.values()) for (const c of r.local.values()){
      if (!c.alive){ try { c.ws.terminate(); } catch (e) {} continue; }
      c.alive = false; try { c.ws.ping(); } catch (e) {}
    }
  }, 20000);
  if (sweep.unref) sweep.unref();

  return {
    accept,
    status(){ return {ok:true, proto:PROTO, max:MAX_PLAYERS, shared:!!bus, linked:bus ? bus.ready : false, rooms:rooms.size}; },
    close(){ clearInterval(beat); clearInterval(sweep); if (bus) bus.close(); },
  };
}
