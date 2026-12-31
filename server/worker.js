// จุดนัดพบและทางสำรองของ คีรันนา นักล่าอสูร สำหรับ Cloudflare Workers (Durable Object หนึ่งตัวต่อหนึ่งห้อง)
// พูด MQTT 3.1.1 เท่าที่ scripts/net/meet.gd ใช้: CONNECT SUBSCRIBE PUBLISH(QoS 0) PINGREQ DISCONNECT
// ส่งข้อความต่อในห้องเดียวกันเท่านั้น ไม่เก็บและอ่านเนื้อความไม่ได้ (เกมเข้ารหัสด้วยรหัสห้องก่อนส่ง)
import { DurableObject } from 'cloudflare:workers';
const SITES = ['https://unilight-games.github.io'];
const LOCAL = /^http:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/;
const MAX_LINKS = 10, MAX_BYTES = 49152, MAX_PER_SEC = 120;

export default {
  async fetch(req, env) {
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('kirana monster hunter rooms', { status: 200 });
    const from = req.headers.get('Origin');               // รุ่น Windows ไม่ส่ง Origin
    if (from && !SITES.includes(from) && !LOCAL.test(from)) return new Response('no', { status: 403 });
    const m = new URL(req.url).pathname.match(/^\/r\/([0-9a-f]{28})$/);
    if (!m) return new Response('bad', { status: 400 });
    return env.ROOMS.get(env.ROOMS.idFromName(m[1]), { locationHint: 'apac' }).fetch(req);
  }
};

export class Room extends DurableObject {
  // ใช้ Hibernation API ห้องที่เงียบจึงไม่กินโควตา · หัวข้อที่แต่ละสายฟังเก็บไว้กับสายนั้น
  rate = new Map();
  async fetch(req) {
    if (this.ctx.getWebSockets().length >= MAX_LINKS) return new Response('full', { status: 429 });
    const { 0: client, 1: ws } = new WebSocketPair();
    this.ctx.acceptWebSocket(ws);
    ws.serializeAttachment({ base: 'ulkmh/' + new URL(req.url).pathname.slice(3) + '/', sub: '' });
    const headers = (req.headers.get('Sec-WebSocket-Protocol') || '').includes('mqtt') ? { 'Sec-WebSocket-Protocol': 'mqtt' } : {};
    return new Response(null, { status: 101, webSocket: client, headers });
  }
  webSocketMessage(ws, msg) {
    if (typeof msg === 'string' || msg.byteLength > MAX_BYTES) return ws.close(1003, 'bad');
    const s = Math.floor(Date.now() / 1000), r = this.rate.get(ws);
    if (!r || r.s !== s) this.rate.set(ws, { s, n: 1 }); else if (++r.n > MAX_PER_SEC) return;
    const b = new Uint8Array(msg);
    for (let at = 0; at + 2 <= b.length;) {
      let n = 0, sh = 0, i = at + 1, c;
      do { if (i >= b.length || sh > 21) return ws.close(1002, 'bad'); c = b[i++]; n |= (c & 127) << sh; sh += 7; } while (c > 127);
      if (i + n > b.length) return ws.close(1002, 'bad');
      this.packet(ws, b[at] >> 4, b.subarray(i, i + n), b.subarray(at, i + n));
      at = i + n;
    }
  }
  packet(ws, kind, body, whole) {
    const me = ws.deserializeAttachment();
    const text = i => new TextDecoder().decode(body.subarray(i + 2, i + 2 + (body[i] << 8 | body[i + 1])));
    if (kind === 1) ws.send(new Uint8Array([0x20, 2, 0, 0]));
    else if (kind === 8 && body.length > 4) {
      const t = text(2), ok = t.startsWith(me.base) && t.length < 120;
      if (ok) ws.serializeAttachment({ ...me, sub: t });
      ws.send(new Uint8Array([0x90, 3, body[0], body[1], ok ? 0 : 0x80]));
    } else if (kind === 3 && body.length > 2) {
      const t = text(0);
      if (!t.startsWith(me.base)) return;
      for (const o of this.ctx.getWebSockets()) if (o !== ws && o.readyState === 1 && o.deserializeAttachment().sub === t) o.send(whole);
    } else if (kind === 12) ws.send(new Uint8Array([0xD0, 0]));
    else if (kind === 14) ws.close(1000);
  }
  webSocketClose(ws) { this.rate.delete(ws); try { ws.close(); } catch { } }
  webSocketError(ws) { this.rate.delete(ws); }
}
