// เซิร์ฟเวอร์ห้องของ คีรันนา นักล่าอสูร สำหรับ Cloudflare Workers (Durable Object หนึ่งตัวต่อหนึ่งห้อง)
// โปรโตคอลเดียวกับ scripts/net/relay.gd และ relay.mjs · ไม่เก็บข้อมูลใด ๆ
import { DurableObject } from 'cloudflare:workers';
const MAX = 4, ALL = 255, LET = 'ACDEFGHJKLMNPQRTUVWXY3479';

export default {
  async fetch(req, env) {
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('kirana room server', { status: 200 });
    const p = new URL(req.url).pathname.split('/').filter(Boolean);
    if (p[0] === 'create') {
      for (let i = 0; i < 6; i++) {
        const code = Array.from(crypto.getRandomValues(new Uint8Array(4)), v => LET[v % LET.length]).join('');
        const room = env.ROOMS.get(env.ROOMS.idFromName(code), { locationHint: 'apac' });
        const r = await room.fetch(new Request(`https://room/create/${code}`, req));
        if (r.status === 101) return r;
      }
      return new Response('busy', { status: 503 });
    }
    const code = (p[1] || '').toUpperCase();
    if (p[0] !== 'join' || !/^[A-Z0-9]{4}$/.test(code)) return new Response('bad', { status: 400 });
    return env.ROOMS.get(env.ROOMS.idFromName(code), { locationHint: 'apac' }).fetch(new Request(`https://room/join/${code}`, req));
  }
};

export class Room extends DurableObject {
  // ใช้ Hibernation API ห้องที่เงียบจึงไม่กินโควตา · id ของแต่ละคนเก็บเป็น tag ของการเชื่อมต่อ
  members() {
    const m = new Map();
    for (const ws of this.ctx.getWebSockets()) if (ws.readyState === 1) m.set(ws.deserializeAttachment().id, ws);
    return m;
  }
  async fetch(req) {
    const [, kind, code] = new URL(req.url).pathname.split('/');
    const m = this.members();
    if (kind === 'create' && m.has(0)) return new Response('used', { status: 409 });
    const { 0: client, 1: ws } = new WebSocketPair();
    const e = kind === 'create' ? '' : !m.has(0) ? 'none' : m.get(0).deserializeAttachment().lock ? 'started' : m.size >= MAX ? 'full' : '';
    if (e) {
      ws.accept(); ws.send(JSON.stringify({ t: 'err', e })); ws.close(1000, e);
      return new Response(null, { status: 101, webSocket: client });
    }
    let id = 0;
    if (kind !== 'create') { id = 1; while (m.has(id)) id++; }
    this.ctx.acceptWebSocket(ws);
    ws.serializeAttachment({ id, lock: false });
    ws.send(JSON.stringify({ t: 'room', code, id, peers: [...m.keys()] }));
    for (const o of m.values()) o.send(JSON.stringify({ t: 'in', id }));
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, msg) {
    const at = ws.deserializeAttachment();
    if (typeof msg === 'string') {
      try { const d = JSON.parse(msg); if (d.t === 'lock' && at.id === 0) ws.serializeAttachment({ id: 0, lock: !!d.v }); } catch { }
      return;
    }
    if (msg.byteLength < 2 || msg.byteLength > 65536) return;
    const b = new Uint8Array(msg), to = b[0]; b[0] = at.id;
    for (const [k, o] of this.members()) if (k !== at.id && (to === ALL || to === k)) o.send(b);
  }
  webSocketClose(ws) { this.gone(ws); }
  webSocketError(ws) { this.gone(ws); }
  gone(ws) {
    const { id } = ws.deserializeAttachment();
    for (const [k, o] of this.members()) {
      if (o === ws || k === id) continue;
      o.send(JSON.stringify(id === 0 ? { t: 'closed' } : { t: 'out', id }));
      if (id === 0) o.close(1000, 'closed');
    }
    try { ws.close(); } catch { }
  }
}
