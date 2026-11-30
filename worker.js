// Chat en vivo — servidor (Cloudflare Worker + Durable Objects).
// Bindings: ROOM -> clase Room, REG -> clase Registry (avisos de salas abiertas para el administrador). Variables opcionales: ADMIN_KEY (secreto), ALLOWED_ORIGIN (ej. https://usuario.github.io)

// Acepta enlaces de YouTube o enlaces directos https a un archivo de video.
function parseVideo(u) {
  u = String(u || "").trim();
  if (u.length > 500) return null;
  let url; try { url = new URL(u); } catch { return null; }
  if (url.protocol !== "https:") return null;
  if (/^(localhost|[\d.]+|\[.*\])$/i.test(url.hostname)) return null;
  const h = url.hostname.replace(/^www\.|^m\./, "");
  let id = null;
  if (h === "youtu.be") id = url.pathname.slice(1).split("/")[0];
  else if (h === "youtube.com" || h === "music.youtube.com") {
    if (url.pathname === "/watch") id = url.searchParams.get("v");
    else { const m = url.pathname.match(/^\/(?:shorts|embed|live)\/([^/?]+)/); if (m) id = m[1]; }
  }
  if (id !== null) return /^[A-Za-z0-9_-]{11}$/.test(id || "") ? { kind: "yt", id } : null;
  if (/\.(mp4|webm|m4v|mov|ogv|m3u8)$/i.test(url.pathname)) return { kind: "file", url: url.href };
  return null;
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname !== "/ws" && url.pathname !== "/admin-ws") return new Response("Chat en vivo: servidor activo (v14)");
    if (req.headers.get("Upgrade") !== "websocket") return new Response("Se requiere WebSocket", { status: 426 });
    // ALLOWED_ORIGIN admite varios sitios separados por coma. Si está vacía, acepta cualquiera.
    const okOrigins = (env.ALLOWED_ORIGIN || "").split(",").map(x => x.trim()).filter(Boolean);
    if (okOrigins.length && !okOrigins.includes(req.headers.get("Origin") || ""))
      return new Response("Origen no permitido", { status: 403 });
    if (url.pathname === "/admin-ws") return env.REG.get(env.REG.idFromName("main")).fetch(req);
    const room = (url.searchParams.get("room") || "general").toLowerCase().replace(/[^a-z0-9-]/g, "").slice(0, 30) || "general";
    return env.ROOM.get(env.ROOM.idFromName(room)).fetch(req);
  }
};

export class Room {
  constructor(state, env) { this.state = state; this.env = env; }

  async fetch(req) {
    if (req.method === "POST") {
      let b;
      try { b = await req.json(); } catch { return new Response("bad", { status: 400 }); }
      if (!this.env.ADMIN_KEY || b.key !== this.env.ADMIN_KEY) return new Response("no", { status: 403 });
      if (b.act === "clear") {
        const msgs = (await this.state.storage.get("msgs")) || [];
        for (const m of msgs) if (m.id && !m.gone) await this.state.storage.delete("m:" + m.id);
        await this.state.storage.put("msgs", []);
        this.broadcast({ t: "cleared" });
      } else if (b.act === "close") {
        this.broadcast({ t: "closed" });
        for (const w of this.state.getWebSockets()) { try { w.close(1000, "closed"); } catch {} }
        await this.state.storage.deleteAll();
      } else return new Response("bad", { status: 400 });
      return new Response("ok");
    }
    const pair = new WebSocketPair();
    this.state.acceptWebSocket(pair[1]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  async webSocketMessage(ws, raw) {
    let d;
    try { d = JSON.parse(raw); } catch { return; }
    if (d.t === "hi") {
      const pw = String(d.pw || "").slice(0, 40);
      // El administrador entra a cualquier sala con la clave ADMIN_KEY (secreto del Worker).
      const isAdmin = !!this.env.ADMIN_KEY && pw === this.env.ADMIN_KEY;
      let isNew = false;
      if (!isAdmin) {
        const h = await this.hash(pw);
        let stored = await this.state.storage.get("pw");
        if (stored === undefined) { stored = h; isNew = true; await this.state.storage.put("pw", h); }
        if (stored !== h) { ws.send(JSON.stringify({ t: "deny" })); ws.close(1008, "pw"); return; }
      }
      const tok = String(d.tok || "").slice(0, 40);
      const o = tok.length >= 8 ? await this.hash("tok:" + tok) : "";
      // Datos de la sala para el panel del administrador (nombre y si tiene contraseña).
      const rn = String(d.room || "").toLowerCase().replace(/[^a-z0-9-]/g, "").slice(0, 30);
      if (rn && !(await this.state.storage.get("rname"))) await this.state.storage.put("rname", rn);
      if (isNew) await this.state.storage.put("hasPw", pw.length > 0);
      // Aviso al administrador: alguien entra a una sala que estaba vacía (o que se crea por primera vez).
      const others = this.state.getWebSockets().filter(w => w !== ws && w.deserializeAttachment());
      if (!isAdmin && (isNew || others.length === 0)) {
        try {
          const stub = this.env.REG.get(this.env.REG.idFromName("main"));
          this.state.waitUntil(stub.fetch("https://registry/open", { method: "POST", body: JSON.stringify({
            room: String(d.room || "").toLowerCase().replace(/[^a-z0-9-]/g, "").slice(0, 30),
            name: String(d.name || "Anónimo").slice(0, 24), isNew, ts: Date.now() }) }).catch(() => {}));
        } catch {}
      }
      ws.serializeAttachment({ name: String(d.name || "Anónimo").slice(0, 24), uid: String(d.uid || "").slice(0, 20), admin: isAdmin, o, cid: String(d.cid || "").slice(0, 16) });
      const msgs = (await this.state.storage.get("msgs")) || [];
      ws.send(JSON.stringify({ t: "hist", msgs: msgs.map(x => this.pub(x)) }));
      if (isAdmin) ws.send(JSON.stringify({ t: "admin" }));
      ws.send(JSON.stringify({ t: "locs", list: this.locList() }));
      ws.send(JSON.stringify({ t: "tv", s: await this.tvOut() }));
      this.count();
      return;
    }
    const me = ws.deserializeAttachment();
    if (!me) return;
    if (d.t === "setpw") {
      if (!me.admin) return;
      await this.state.storage.put("pw", await this.hash(String(d.pw || "").slice(0, 40)));
      await this.state.storage.put("hasPw", String(d.pw || "").slice(0, 40).length > 0);
      ws.send(JSON.stringify({ t: "pwok" }));
      this.count();
      return;
    }
    if (d.t === "tv-load") {
      const v = parseVideo(d.url);
      if (!v) { ws.send(JSON.stringify({ t: "err", text: "Enlace no válido. Usa un enlace de YouTube o un enlace directo a un video (.mp4, .webm o .m3u8) que empiece con https." })); return; }
      const cur = await this.state.storage.get("tv");
      if (cur && !me.admin && cur.cid !== me.cid && this.isHere(cur.cid)) {
        ws.send(JSON.stringify({ t: "err", text: "Ya hay un video en reproducción. Pídele a " + cur.name + " que lo cierre." })); return;
      }
      const now = Date.now();
      const st = { ...v, cid: me.cid, name: me.name, playing: true, time: 0, ts: now, started: now };
      await this.state.storage.put("tv", st);
      this.broadcast({ t: "tv", s: this.tvView(st) });
      return;
    }
    if (d.t === "tv-ctl") {
      const cur = await this.state.storage.get("tv");
      if (!cur || (!me.admin && cur.cid !== me.cid)) return;
      const time = Number(d.time);
      cur.playing = !!d.playing; cur.time = time >= 0 && time < 259200 ? time : 0; cur.ts = Date.now();
      await this.state.storage.put("tv", cur);
      this.broadcast({ t: "tv-sync", playing: cur.playing, time: cur.time, from: me.cid }, ws);
      return;
    }
    if (d.t === "tv-stop") {
      const cur = await this.state.storage.get("tv");
      if (!cur || (!me.admin && cur.cid !== me.cid && this.isHere(cur.cid))) return;
      await this.state.storage.delete("tv");
      this.broadcast({ t: "tv", s: null });
      return;
    }
    if (d.t === "tv-take") {
      const cur = await this.state.storage.get("tv");
      if (!cur || (!me.admin && this.isHere(cur.cid))) return;
      cur.cid = me.cid; cur.name = me.name;
      await this.state.storage.put("tv", cur);
      this.broadcast({ t: "tv", s: this.tvView(cur) });
      return;
    }
    if (d.t === "loc") {
      const lat = Number(d.lat), lon = Number(d.lon);
      if (!(lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180)) return;
      // Ubicación aproximada (~100 m): se redondea y NO se guarda; solo vive mientras la conexión está abierta.
      me.lat = Math.round(lat * 1000) / 1000; me.lon = Math.round(lon * 1000) / 1000;
      ws.serializeAttachment(me); this.sendLocs();
      return;
    }
    if (d.t === "loc-off") {
      delete me.lat; delete me.lon; ws.serializeAttachment(me); this.sendLocs();
      return;
    }
    if (d.t === "call-join") {
      if (!me.cid) return;
      const live = this.state.getWebSockets().filter(w => { const a = w.deserializeAttachment(); return a && a.call && w !== ws; });
      if (live.length >= 6) { ws.send(JSON.stringify({ t: "call-full" })); return; }
      me.call = true; ws.serializeAttachment(me);
      ws.send(JSON.stringify({ t: "call-peers", peers: live.map(w => { const a = w.deserializeAttachment(); return { cid: a.cid, name: a.name }; }) }));
      return;
    }
    if (d.t === "call-leave") {
      if (me.call) { me.call = false; ws.serializeAttachment(me); this.callBroadcast({ t: "call-left", cid: me.cid }, ws); }
      return;
    }
    if (d.t === "sig") {
      if (!me.call) return;
      const data = d.data;
      if (JSON.stringify(data || "").length > 20000) return;
      const to = String(d.to || "");
      for (const w of this.state.getWebSockets()) {
        const a = w.deserializeAttachment();
        if (a && a.call && a.cid === to) { try { w.send(JSON.stringify({ t: "sig", from: me.cid, name: me.name, data })); } catch {} break; }
      }
      return;
    }
    if (d.t === "clear") {
      if (!me.admin) return;
      const msgs = (await this.state.storage.get("msgs")) || [];
      for (const m of msgs) if (m.id && !m.gone) await this.state.storage.delete("m:" + m.id);
      await this.state.storage.put("msgs", []);
      this.broadcast({ t: "cleared" });
      return;
    }
    if (d.t === "del") {
      const msgs = (await this.state.storage.get("msgs")) || [];
      const i = msgs.findIndex(x => x.ts === d.ts);
      if (i < 0) return;
      const m = msgs[i];
      // Solo puede borrar quien lo escribió (por su clave secreta) o el administrador.
      if (!me.admin && !(m.o && m.o === me.o)) return;
      msgs.splice(i, 1);
      if (m.id && !m.gone) await this.state.storage.delete("m:" + m.id);
      await this.state.storage.put("msgs", msgs);
      this.broadcast({ t: "del", ts: m.ts });
      return;
    }
    if (d.t === "get") {
      const id = String(d.id || "").slice(0, 16);
      ws.send(JSON.stringify({ t: "media", id, data: (await this.state.storage.get("m:" + id)) || null }));
      return;
    }
    if (d.t === "media") {
      const data = String(d.data || "");
      const ok = data.length <= (d.kind === "audio" ? 300000 : 150000) && (
        (d.kind === "image" && /^data:image\/(jpeg|png|webp);base64,[A-Za-z0-9+\/=]+$/.test(data)) ||
        (d.kind === "audio" && /^data:audio\/(webm|mp4|ogg|mpeg|aac|x-m4a)(;codecs=[a-z0-9.,]+)?;base64,[A-Za-z0-9+\/=]+$/i.test(data)));
      if (!ok) { ws.send(JSON.stringify({ t: "err", text: "No se pudo enviar el archivo: es muy pesado o el formato no es válido." })); return; }
      const id = crypto.randomUUID().slice(0, 8);
      await this.state.storage.put("m:" + id, data);
      const m = { t: "msg", name: me.name, uid: me.uid, text: "", kind: d.kind, id, ts: Date.now(), o: me.o };
      let msgs = (await this.state.storage.get("msgs")) || [];
      if (msgs.length) m.ts = Math.max(m.ts, msgs[msgs.length - 1].ts + 1);
      msgs.push(m);
      msgs = await this.trim(msgs);
      await this.state.storage.put("msgs", msgs);
      this.broadcast(this.pub(m));
      return;
    }
    if (d.t === "typ") {
      this.broadcast({ t: "typ", name: me.name, uid: me.uid }, ws);
    } else if (d.t === "msg") {
      const text = String(d.text || "").trim().slice(0, 1000);
      if (!text) return;
      const m = { t: "msg", name: me.name, uid: me.uid, text, ts: Date.now(), o: me.o };
      const msgs = (await this.state.storage.get("msgs")) || [];
      if (msgs.length) m.ts = Math.max(m.ts, msgs[msgs.length - 1].ts + 1);
      msgs.push(m);
      await this.state.storage.put("msgs", await this.trim(msgs));
      this.broadcast(this.pub(m));
    }
  }

  // Guarda los últimos 100 mensajes y los archivos de los últimos 20 mensajes con foto o audio.
  async trim(msgs) {
    while (msgs.length > 100) { const o = msgs.shift(); if (o.id && !o.gone) await this.state.storage.delete("m:" + o.id); }
    const live = msgs.filter(x => x.id && !x.gone);
    while (live.length > 20) { const o = live.shift(); o.gone = true; await this.state.storage.delete("m:" + o.id); }
    return msgs;
  }

  isHere(cid) {
    return this.state.getWebSockets().some(w => { const a = w.deserializeAttachment(); return a && a.cid === cid; });
  }
  tvView(st) {
    return { kind: st.kind, id: st.id, url: st.url, host: { cid: st.cid, name: st.name }, playing: st.playing,
      time: st.playing ? st.time + (Date.now() - st.ts) / 1000 : st.time };
  }
  async tvOut() {
    const st = await this.state.storage.get("tv");
    if (!st) return null;
    if (Date.now() - st.started > 8 * 3600 * 1000) { await this.state.storage.delete("tv"); return null; }
    return this.tvView(st);
  }

  locList(except) {
    const out = [];
    for (const w of this.state.getWebSockets()) {
      if (w === except) continue;
      const a = w.deserializeAttachment();
      if (a && typeof a.lat === "number") out.push({ cid: a.cid, name: a.name, lat: a.lat, lon: a.lon });
    }
    return out;
  }
  sendLocs(except) { this.broadcast({ t: "locs", list: this.locList(except) }, except); }

  callBroadcast(obj, except) {
    const s = JSON.stringify(obj);
    for (const w of this.state.getWebSockets()) {
      const a = w.deserializeAttachment();
      if (w !== except && a && a.call) { try { w.send(s); } catch {} }
    }
  }

  pub(m) { const { o, ...r } = m; return r; }

  async hash(pw) {
    const b = await crypto.subtle.digest("SHA-256", new TextEncoder().encode("chat-en-vivo:" + pw));
    return [...new Uint8Array(b)].map(x => x.toString(16).padStart(2, "0")).join("");
  }

  webSocketClose(ws) {
    const a = ws.deserializeAttachment();
    if (a && a.call) this.callBroadcast({ t: "call-left", cid: a.cid }, ws);
    if (a && typeof a.lat === "number") this.sendLocs(ws);
    try { ws.close(); } catch {}
    this.count(ws);
  }
  webSocketError(ws) { this.webSocketClose(ws); }

  broadcast(obj, except) {
    const s = JSON.stringify(obj);
    // Solo a conexiones que ya entraron a la sala (con contraseña correcta).
    for (const w of this.state.getWebSockets()) if (w !== except && w.deserializeAttachment()) { try { w.send(s); } catch {} }
  }
  count(except) {
    // Una persona cuenta una sola vez aunque tenga conexiones viejas abiertas (se agrupa por uid).
    const seen = new Map();
    for (const w of this.state.getWebSockets()) {
      if (w === except) continue;
      const a = w.deserializeAttachment();
      if (a) seen.set(a.uid || a.cid, { name: a.name, cid: a.cid, admin: !!a.admin });
    }
    const full = [...seen.values()];
    const list = full.map(x => ({ name: x.name, cid: x.cid }));
    this.broadcast({ t: "n", n: list.length, list }, except);
    const guests = full.filter(x => !x.admin);
    this.state.waitUntil(this.report(guests.length, guests.map(x => x.name)));
  }

  // Avisa al registro central cuánta gente hay en esta sala (sin contar al administrador).
  async report(n, names) {
    try {
      const room = await this.state.storage.get("rname");
      if (!room) return;
      const locked = !!(await this.state.storage.get("hasPw"));
      await this.env.REG.get(this.env.REG.idFromName("main")).fetch("https://registry/presence", {
        method: "POST", body: JSON.stringify({ room, n, names, locked }) });
    } catch {}
  }
}

// Registro central de salas abiertas. El panel del administrador (admin.html) se conecta aquí.
export class Registry {
  constructor(state, env) { this.state = state; this.env = env; }

  async fetch(req) {
    const url = new URL(req.url);
    if (req.method === "POST" && url.pathname === "/open") {
      let e;
      try { e = await req.json(); } catch { return new Response("bad", { status: 400 }); }
      const ev = { room: String(e.room || "").slice(0, 30), name: String(e.name || "").slice(0, 24), isNew: !!e.isNew, ts: Number(e.ts) || Date.now() };
      const log = (await this.state.storage.get("log")) || [];
      log.push(ev);
      await this.state.storage.put("log", log.slice(-100));
      const s = JSON.stringify({ t: "open", ev });
      for (const w of this.state.getWebSockets()) {
        const a = w.deserializeAttachment();
        if (a && a.ok) { try { w.send(s); } catch {} }
      }
      return new Response("ok");
    }
    if (req.method === "POST" && url.pathname === "/presence") {
      let e;
      try { e = await req.json(); } catch { return new Response("bad", { status: 400 }); }
      const room = String(e.room || "").toLowerCase().replace(/[^a-z0-9-]/g, "").slice(0, 30);
      if (!room) return new Response("ok");
      const rooms = (await this.state.storage.get("rooms")) || {};
      const prev = rooms[room] || {};
      rooms[room] = {
        n: Math.max(0, Math.min(500, Number(e.n) || 0)),
        names: Array.isArray(e.names) ? e.names.slice(0, 20).map(x => String(x).slice(0, 24)) : [],
        locked: !!e.locked, ts: Date.now(), first: prev.first || Date.now()
      };
      const keys = Object.keys(rooms);
      if (keys.length > 300) {
        keys.filter(k => rooms[k].n === 0).sort((a, b) => rooms[a].ts - rooms[b].ts).slice(0, keys.length - 300).forEach(k => delete rooms[k]);
      }
      await this.state.storage.put("rooms", rooms);
      await this.pushRooms();
      return new Response("ok");
    }
    const pair = new WebSocketPair();
    this.state.acceptWebSocket(pair[1]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  async roomsList() {
    const rooms = (await this.state.storage.get("rooms")) || {};
    return Object.entries(rooms).map(([room, v]) => ({ room, ...v }));
  }

  async pushRooms() {
    const s = JSON.stringify({ t: "rooms", rooms: await this.roomsList() });
    for (const w of this.state.getWebSockets()) {
      const a = w.deserializeAttachment();
      if (a && a.ok) { try { w.send(s); } catch {} }
    }
  }

  async webSocketMessage(ws, raw) {
    let d;
    try { d = JSON.parse(raw); } catch { return; }
    if (d.t === "cmd") {
      const a = ws.deserializeAttachment();
      if (!a || !a.ok) return;
      const room = String(d.room || "").toLowerCase().replace(/[^a-z0-9-]/g, "").slice(0, 30);
      if (!room || (d.act !== "clear" && d.act !== "close")) return;
      try {
        const r = await this.env.ROOM.get(this.env.ROOM.idFromName(room)).fetch("https://room/admin", {
          method: "POST", body: JSON.stringify({ act: d.act, key: this.env.ADMIN_KEY }) });
        if (!r.ok) throw new Error("fail");
        if (d.act === "close") {
          const rooms = (await this.state.storage.get("rooms")) || {};
          delete rooms[room];
          await this.state.storage.put("rooms", rooms);
          await this.pushRooms();
        }
        ws.send(JSON.stringify({ t: "cmd-ok", act: d.act, room }));
      } catch { ws.send(JSON.stringify({ t: "cmd-err" })); }
      return;
    }
    if (d.t !== "auth") return;
    if (!this.env.ADMIN_KEY || String(d.key || "") !== this.env.ADMIN_KEY) {
      ws.send(JSON.stringify({ t: "deny" })); ws.close(1008, "no"); return;
    }
    ws.serializeAttachment({ ok: true });
    ws.send(JSON.stringify({ t: "log", log: (await this.state.storage.get("log")) || [] }));
    ws.send(JSON.stringify({ t: "rooms", rooms: await this.roomsList() }));
  }

  webSocketClose(ws) { try { ws.close(); } catch {} }
  webSocketError() {}
}
