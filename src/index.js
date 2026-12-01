import { DurableObject } from "cloudflare:workers";

const MAX_PLAYERS = 3;
const clean = (v, d = 0, lo = -1e6, hi = 1e6) => {
  v = Number(v);
  return Number.isFinite(v) ? Math.max(lo, Math.min(hi, v)) : d;
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("Expected WebSocket", { status: 426 });
      }
      const room =
        (url.searchParams.get("room") || "main").slice(0, 32).replace(/[^\w-]/g, "") || "main";
      const stub = env.ROOM.get(env.ROOM.idFromName(room));
      return stub.fetch(request);
    }
    return new Response("Not found", { status: 404 });
  },
};

export class Room extends DurableObject {
  broadcast(obj, except) {
    const msg = JSON.stringify(obj);
    for (const s of this.ctx.getWebSockets()) {
      if (s === except) continue;
      try { s.send(msg); } catch {}
    }
  }

  async fetch() {
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    const current = this.ctx.getWebSockets();
    this.ctx.acceptWebSocket(server);

    if (current.length >= MAX_PLAYERS) {
      server.send(JSON.stringify({ type: "full" }));
      server.close(1008, "room full");
      return new Response(null, { status: 101, webSocket: client });
    }

    const used = new Set(current.map((s) => s.deserializeAttachment()?.slot));
    let slot = 0;
    while (used.has(slot)) slot++;

    server.serializeAttachment({ slot, lv: 0, x: 0, y: 0, d: 0, w: 0 });
    const players = current
      .map((s) => s.deserializeAttachment())
      .filter(Boolean);
    server.send(JSON.stringify({ type: "hello", slot, players }));
    return new Response(null, { status: 101, webSocket: client });
  }

  webSocketMessage(ws, message) {
    let m;
    try { m = JSON.parse(message); } catch { return; }
    const a = ws.deserializeAttachment();
    if (!a) return;

    if (m.type === "s") {
      a.lv = clean(m.lv, 0, 0, 99) | 0;
      a.x = clean(m.x, 0, -50, 800);
      a.y = clean(m.y, 0, -50, 600);
      a.d = clean(m.d, 0, 0, 1e6) | 0;
      ws.serializeAttachment(a);
      this.broadcast({ type: "s", slot: a.slot, lv: a.lv, x: a.x, y: a.y, d: a.d }, ws);
    } else if (m.type === "win") {
      a.w++;
      a.lv = 0;
      a.d = 0;
      ws.serializeAttachment(a);
      this.broadcast({ type: "win", slot: a.slot, w: a.w });
    }
  }

  webSocketClose(ws, code, reason) {
    const a = ws.deserializeAttachment();
    try { ws.close(code, reason); } catch {}
    if (a) this.broadcast({ type: "leave", slot: a.slot }, ws);
  }

  webSocketError(ws) {
    this.webSocketClose(ws, 1011, "error");
  }
}
