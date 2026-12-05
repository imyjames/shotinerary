// Shotinerary on its own (Home Screen app): stores everything on this device, no sign-in.
// It stands in for the Claude page runtime the app was first built on (window.claude.use "db" / "assets"),
// so the same app code runs here unchanged.
(() => {
  window.SHOT_LOCAL = true;
  const DBN = "shotinerary", VER = 1;
  const open = () => new Promise((res, rej) => {
    const r = indexedDB.open(DBN, VER);
    r.onupgradeneeded = () => { const d = r.result; if (!d.objectStoreNames.contains("docs")) d.createObjectStore("docs"); if (!d.objectStoreNames.contains("blobs")) d.createObjectStore("blobs"); };
    r.onsuccess = () => res(r.result); r.onerror = () => rej(r.error);
  });
  let idb = null;
  const tx = (store, mode, fn) => new Promise((res, rej) => { const t = idb.transaction(store, mode); const s = t.objectStore(store); const out = fn(s); t.oncomplete = () => res(out && out.result !== undefined ? out.result : out); t.onerror = () => rej(t.error); t.onabort = () => rej(t.error); });
  const all = (store) => new Promise((res, rej) => { const out = []; const t = idb.transaction(store, "readonly"); const c = t.objectStore(store).openCursor(); c.onsuccess = () => { const cur = c.result; if (cur) { out.push([cur.key, cur.value]); cur.continue(); } else res(out); }; c.onerror = () => rej(c.error); });

  const docs = {};           // { collection: { id: data } }
  const blobs = new Map();   // id -> Blob
  const urls = new Map();    // id -> object URL
  const subs = {};
  const coll = (c) => (docs[c] = docs[c] || {});
  const clone = (v) => JSON.parse(JSON.stringify(v));
  const snap = (c) => { const d = Object.entries(coll(c)).map(([id, v]) => ({ id, exists: true, data: () => clone(v), metadata: {} })); return { docs: d, size: d.length, empty: !d.length, metadata: { fromCache: false, hasPendingWrites: false }, docChanges: () => [] }; };
  const emit = (c) => (subs[c] || []).forEach((fn) => { try { fn(snap(c)); } catch (e) { console.error(e); } });
  const ready = (async () => {
    idb = await open();
    for (const [k, v] of await all("docs")) { const i = k.indexOf("/"); coll(k.slice(0, i))[k.slice(i + 1)] = v; }
    for (const [k, v] of await all("blobs")) blobs.set(k, v);
    try { if (navigator.storage && navigator.storage.persist) await navigator.storage.persist(); } catch {}
  })();
  const put = (c, id, v) => tx("docs", "readwrite", (s) => s.put(v, c + "/" + id));
  const del = (c, id) => tx("docs", "readwrite", (s) => s.delete(c + "/" + id));
  const db = {
    collection: (c) => ({
      onSnapshot(next) { (subs[c] = subs[c] || []).push(next); ready.then(() => next(snap(c))); return () => { subs[c] = (subs[c] || []).filter((f) => f !== next); }; },
      doc: (id) => ({
        async set(v) { await ready; v = clone(v); await put(c, id, v); coll(c)[id] = v; emit(c); },
        async update(v) { await ready; const cur = coll(c)[id]; if (!cur) throw { code: "not_found", message: "Not found" }; const nv = { ...cur, ...clone(v) }; await put(c, id, nv); coll(c)[id] = nv; emit(c); },
        async delete() { await ready; await del(c, id); delete coll(c)[id]; emit(c); },
      }),
    }),
  };
  const newId = () => [...crypto.getRandomValues(new Uint8Array(16))].map((b) => b.toString(16).padStart(2, "0")).join("");
  const assets = {
    async upload(blob) { await ready; const id = newId(); await tx("blobs", "readwrite", (s) => s.put(blob, id)); blobs.set(id, blob); return { id, url: window.shotBlobUrl(id), sizeBytes: blob.size, contentType: blob.type }; },
    async delete(id) { await ready; await tx("blobs", "readwrite", (s) => s.delete(id)); const had = blobs.delete(id); if (urls.has(id)) { URL.revokeObjectURL(urls.get(id)); urls.delete(id); } return { deleted: had }; },
    async list() { await ready; let bytes = 0; for (const b of blobs.values()) bytes += b.size; let max = 0; try { max = (await navigator.storage.estimate()).quota || 0; } catch {} return { assets: [], usage: { files: blobs.size, bytes, maxFiles: 100000, maxBytes: max || 1e9 } }; },
  };
  // Images: in-page links to the photos kept on this device
  window.shotBlobUrl = (id) => { if (urls.has(id)) return urls.get(id); const b = blobs.get(id); if (!b) return ""; const u = URL.createObjectURL(b); urls.set(id, u); return u; };
  // ---------- Photo finder: Jamie's own AI key (Anthropic), kept on this device only, never in backups ----------
  const KEY = "shot.aiKey", SPENT = "shot.aiSpent";
  const lsg = (k) => { try { return localStorage.getItem(k); } catch { return null; } };
  const lss = (k, v) => { try { v === null ? localStorage.removeItem(k) : localStorage.setItem(k, v); } catch {} };
  window.shotAIKey = () => lsg(KEY);
  window.shotSetAIKey = (k) => lss(KEY, k ? String(k).trim() : null);
  // Checks a key without spending anything (lists the models). Returns "ok", "bad" or "offline".
  window.shotCheckAIKey = async (k) => { try { const r = await fetch("https://api.anthropic.com/v1/models?limit=1", { headers: { "x-api-key": k, "anthropic-version": "2023-06-01", "anthropic-dangerous-direct-browser-access": "true" } }); return r.ok ? "ok" : r.status === 401 || r.status === 403 ? "bad" : "offline"; } catch { return "offline"; } };
  window.shotAISpent = () => Number(lsg(SPENT)) || 0; // dollars, worked out from what Anthropic reports for each request
  // Sends a smaller copy of the photo (long side 1568 px, the size Claude reads best). Cheaper and well under the size limit.
  const shrink = (blob) => new Promise((res, rej) => {
    const u = URL.createObjectURL(blob), im = new Image();
    im.onload = () => { const s = Math.min(1, 1568 / Math.max(im.naturalWidth, im.naturalHeight)); const cv = document.createElement("canvas"); cv.width = Math.round(im.naturalWidth * s); cv.height = Math.round(im.naturalHeight * s); cv.getContext("2d").drawImage(im, 0, 0, cv.width, cv.height); URL.revokeObjectURL(u); cv.toBlob((b) => b ? res(b) : rej({ code: "image_rejected" }), "image/jpeg", 0.85); };
    im.onerror = () => { URL.revokeObjectURL(u); rej({ code: "image_rejected" }); };
    im.src = u;
  });
  const dataUrl = (b) => new Promise((res, rej) => { const r = new FileReader(); r.onload = () => res(r.result); r.onerror = () => rej(r.error); r.readAsDataURL(b); });
  const b64 = async (b) => { const s = await dataUrl(b); return s.slice(s.indexOf(",") + 1); };
  // Streaming (Suggest spots): the answer arrives bit by bit, so the iPhone never sees a silent connection and gives up.
  // Rebuilds the same message a normal reply would give (text, thinking with signatures, searches and results).
  async function readStream(r, signal) {
    const msg = { content: [], usage: {}, stop_reason: null }, rd = r.body.getReader(), dec = new TextDecoder(); let buf = "";
    const handle = (ev) => {
      if (ev.type === "message_start") Object.assign(msg.usage, (ev.message && ev.message.usage) || {});
      else if (ev.type === "content_block_start") { const b = { ...ev.content_block }; if (b.type === "server_tool_use" || b.type === "tool_use") { b._json = ""; } msg.content[ev.index] = b; }
      else if (ev.type === "content_block_delta") { const b = msg.content[ev.index], d = ev.delta || {}; if (!b) return;
        if (d.type === "text_delta") b.text = (b.text || "") + d.text;
        else if (d.type === "thinking_delta") b.thinking = (b.thinking || "") + d.thinking;
        else if (d.type === "signature_delta") b.signature = (b.signature || "") + d.signature;
        else if (d.type === "input_json_delta") b._json += d.partial_json;
        else if (d.type === "citations_delta") (b.citations = b.citations || []).push(d.citation); }
      else if (ev.type === "content_block_stop") { const b = msg.content[ev.index]; if (b && "_json" in b) { try { b.input = b._json ? JSON.parse(b._json) : (b.input || {}); } catch {} delete b._json; } }
      else if (ev.type === "message_delta") { if (ev.delta && ev.delta.stop_reason) msg.stop_reason = ev.delta.stop_reason; Object.assign(msg.usage, ev.usage || {}); }
      else if (ev.type === "error") { const m = ((ev.error && ev.error.message) || "").toLowerCase(); throw /overload|rate/.test(m + ((ev.error && ev.error.type) || "")) ? { code: "busy" } : { code: "api_error", detail: (ev.error && ev.error.message) || "stream error" }; }
    };
    try {
      for (;;) {
        const { value, done } = await rd.read(); if (done) break; ai.lastByte = Date.now();
        buf += dec.decode(value, { stream: true });
        let i; while ((i = buf.indexOf("\n\n")) >= 0) { const chunk = buf.slice(0, i); buf = buf.slice(i + 2);
          const data = chunk.split("\n").filter((l) => l.startsWith("data:")).map((l) => l.slice(5).trim()).join("");
          if (data) { let ev = null; try { ev = JSON.parse(data); } catch {} if (ev) handle(ev); } }
      }
    } catch (e) { if (e && e.code) throw e; throw { code: signal && signal.aborted ? "cancelled" : "network" }; }
    if (!msg.stop_reason) throw { code: "network" }; // cut off part-way
    msg.content = msg.content.filter(Boolean); return msg;
  }
  const ai = {
    async limits() { return { images: { maxInputBytes: 60e6, mediaTypes: null } }; },
    async json(prompt, opts = {}) {
      const key = lsg(KEY); if (!key) throw { code: "no_key" };
      const content = [];
      for (const im of [].concat(opts.images || [])) content.push({ type: "image", source: { type: "base64", media_type: "image/jpeg", data: await b64(await shrink(im)) } });
      content.push({ type: "text", text: prompt });
      const msgs = [{ role: "user", content }], out = [];
      // Web search (Suggest spots): Claude looks up photographers' guides and posts itself. Never Locationscout (Jamie's rule: no competing sites).
      const tools = opts.webSearch ? [{ type: "web_search_20260209", name: "web_search", max_uses: 6, blocked_domains: ["locationscout.net", "500px.com"] }] : null;
      let j = null, searches = 0; ai.lastSearches = 0;
      for (let turn = 0; turn < 4; turn++) {
        let r;
        try {
          r = await fetch("https://api.anthropic.com/v1/messages", {
            method: "POST", signal: opts.signal,
            headers: { "content-type": "application/json", "x-api-key": key, "anthropic-version": "2023-06-01", "anthropic-dangerous-direct-browser-access": "true" },
            body: JSON.stringify({ model: "claude-opus-5-5", max_tokens: 32000, thinking: { type: "adaptive" }, ...(opts.effort ? { output_config: { effort: opts.effort } } : {}), ...(tools ? { tools } : {}), ...(opts.stream ? { stream: true } : {}), messages: msgs }),
          });
        } catch (e) { throw { code: e && e.name === "AbortError" ? "cancelled" : "network" }; }
        j = null;
        ai.lastByte = Date.now();
        if (r.ok && /event-stream/.test(r.headers.get("content-type") || "")) j = await readStream(r, opts.signal);
        else try { j = await r.json(); } catch {}
        if (!r.ok) {
          const msg = ((j && j.error && j.error.message) || "").toLowerCase();
          if (r.status === 401 || r.status === 403) throw { code: "bad_key" };
          if (/credit|balance|billing/.test(msg)) throw { code: "no_credit" };
          if (r.status === 429 || r.status === 529 || r.status >= 500) throw { code: "busy" };
          if (/image/.test(msg)) throw { code: "image_rejected" };
          if (tools && /web.?search/.test(msg)) throw { code: "no_web_search", detail: (j && j.error && j.error.message) || "" };
          throw { code: "api_error", detail: (j && j.error && j.error.message) || "error " + r.status };
        }
        // Claude Opus 5.5: $4 per million tokens in, $20 per million out; web searches $10 per thousand
        const u = j.usage || {};
        searches += (u.server_tool_use || {}).web_search_requests || 0; ai.lastSearches = searches;
        lss(SPENT, String(window.shotAISpent() + ((u.input_tokens || 0) + (u.cache_creation_input_tokens || 0)) * 4e-6 + (u.cache_read_input_tokens || 0) * 0.2e-6 + (u.output_tokens || 0) * 20e-6 + ((u.server_tool_use || {}).web_search_requests || 0) * 0.01));
        out.push(...(j.content || []));
        if (j.stop_reason !== "pause_turn") break; // a long search turn: let it carry on where it stopped
        msgs.push({ role: "assistant", content: j.content });
      }
      if (j.stop_reason === "refusal") throw { code: "refused" };
      const text = out.filter((b) => b.type === "text").map((b) => b.text).join("");
      if (!text.trim()) throw { code: "empty_completion" };
      // The answer is the last JSON object in the reply (text before it may be notes from the search).
      for (let a = text.lastIndexOf("{\""); a >= 0; a = text.lastIndexOf("{\"", a - 1)) {
        const z = text.lastIndexOf("}"); try { const v = JSON.parse(text.slice(a, z + 1)); if (v && typeof v === "object") return v; } catch {}
        if (a === 0) break;
      }
      { const a = text.indexOf("{"), z = text.lastIndexOf("}"); try { return JSON.parse(text.slice(a, z + 1)); } catch { throw { code: "invalid_json" }; } }
    },
  };
  // ---------- Shotinerary server (Supabase): Find photo spots runs there, so it survives the phone locking ----------
  // The publishable key is public by design; the server checks spending limits itself and holds the AI key.
  const SERVER = { url: "https://zhkxpxhgsdvkjwrjzifb.supabase.co/functions/v1/find-spots", key: "sb_publishable_MUTPxRBiQQ72FNmnwEs8QQ_SUlQdGdx", on: true };
  const serverOn = () => { const o = lsg("shot.server"); return o === "on" || (SERVER.on && o !== "off"); };
  // Owner code (Jamie's own devices only, 4 Dec 2026): a private link ending #owner=… turns off the daily search limits on this device.
  // Nothing shows in the app for anyone else. On iPhone the Home Screen app keeps its own storage, so there the link is pasted
  // into Settings > Open a Shared City… > Paste a shared link (see the app), which calls this.
  window.shotSetOwner = (link) => { const m = String(link || "").match(/#owner=([A-Za-z0-9]{20,100})\b/); if (!m) return false; try { localStorage.setItem("shot.owner", m[1]); } catch {} return true; };
  if (/^#owner=/.test(location.hash)) { window.shotSetOwner(location.hash); history.replaceState(null, "", location.pathname + location.search); try { sessionStorage.setItem("shot.ownerToast", "1"); } catch {} }  // kept for the tab: the very first visit reloads once while the app installs itself
  // A random id this phone makes for itself (no name, no account), so the server can limit searches per phone (4 Dec 2026).
  const deviceId = () => { let d = lsg("shot.device"); if (!d || !/^[a-z0-9-]{8,64}$/i.test(d)) { d = (crypto.randomUUID ? crypto.randomUUID() : Date.now().toString(36) + "-" + Math.random().toString(36).slice(2, 12)); try { localStorage.setItem("shot.device", d); } catch {} } return d; };
  if (serverOn()) window.shotServer = async (body, signal) => {
    let r;
    try { r = await fetch(SERVER.url, { method: "POST", signal, headers: { "content-type": "application/json", apikey: SERVER.key }, body: JSON.stringify({ ...body, device: deviceId(), ...(lsg("shot.owner") ? { owner: lsg("shot.owner") } : {}) }) }); }
    catch (e) { throw { code: e && e.name === "AbortError" ? "cancelled" : "network" }; }
    let j = null; try { j = await r.json(); } catch {}
    if (!j) throw { code: r.status >= 500 ? "busy" : "network" };
    return j;
  };
  // With the server on, every AI feature goes through it: no AI key on the phone at all (Jamie: friends must never see owner settings).
  const serverAi = {
    async limits() { return ai.limits(); },
    async json(prompt, opts = {}) {
      const images = [];
      for (const im of [].concat(opts.images || []).slice(0, 2)) images.push(await b64(await shrink(im)));
      const j = await window.shotServer({ action: "ask", prompt, images, ...(opts.effort ? { effort: opts.effort } : {}), ...(opts.webSearch ? { web: true } : {}) }, opts.signal);
      if (j.error) throw { code: j.error === "bad_request" || j.error === "server_error" ? "api_error" : j.error, };
      if (!j.result) throw { code: "invalid_json" };
      return j.result;
    },
  };
  if (window.shotServer) { try { localStorage.removeItem(KEY); localStorage.removeItem(SPENT); } catch {} }
  window.claude = { use: async (name) => { await ready; return { db, assets, sample: window.shotServer ? serverAi : lsg(KEY) ? ai : null }[name] || null; } };

  // ---------- Back up and restore (one file with every photo and all your data) ----------
  const toDataUrl = (b) => new Promise((res, rej) => { const r = new FileReader(); r.onload = () => res(r.result); r.onerror = () => rej(r.error); r.readAsDataURL(b); });
  const fromDataUrl = async (u) => (await fetch(u)).blob();
  window.shotBackup = async () => {
    await ready;
    const out = { app: "shotinerary", format: 1, created: new Date().toISOString(), cities: Object.entries(coll("cities")).map(([id, v]) => ({ id, ...v })), photos: Object.entries(coll("photos")).map(([id, v]) => ({ id, ...v })), blobs: {} };
    const need = new Set(out.photos.flatMap((p) => [p.fullId, p.thumbId]).filter(Boolean));
    for (const id of need) { const b = blobs.get(id); if (b) out.blobs[id] = await toDataUrl(b); }
    const file = new File([JSON.stringify(out)], `Shotinerary backup ${out.created.slice(0, 10)}.json`, { type: "application/json" });
    try { localStorage.setItem("shot.lastBackup", out.created); } catch {}
    if (navigator.canShare && navigator.canShare({ files: [file] })) {
      try { await navigator.share({ files: [file], title: "Shotinerary backup" }); return { shared: true, photos: out.photos.length }; }
      catch (e) { if (e && e.name === "AbortError") return { cancelled: true }; }
    }
    const a = document.createElement("a"); a.href = URL.createObjectURL(file); a.download = file.name; document.body.appendChild(a); a.click(); setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 5000);
    return { downloaded: true, photos: out.photos.length };
  };
  // Reads a .zip (stored or compressed) into a list of files, using the browser's own decompressor.
  const unzip = async (zip) => {
    const buf = new Uint8Array(await zip.arrayBuffer()); const v = new DataView(buf.buffer); const out = [];
    let e = buf.length - 22; while (e >= 0 && v.getUint32(e, true) !== 0x06054b50) e--;
    if (e < 0) throw new Error("That zip file looks damaged.");
    let p = v.getUint32(e + 16, true); const n = v.getUint16(e + 10, true);
    for (let i = 0; i < n; i++) {
      const method = v.getUint16(p + 10, true), csize = v.getUint32(p + 20, true), nl = v.getUint16(p + 28, true), xl = v.getUint16(p + 30, true), cl = v.getUint16(p + 32, true), lo = v.getUint32(p + 42, true);
      const name = new TextDecoder().decode(buf.subarray(p + 46, p + 46 + nl)); p += 46 + nl + xl + cl;
      const ds = lo + 30 + v.getUint16(lo + 26, true) + v.getUint16(lo + 28, true); const raw = buf.subarray(ds, ds + csize);
      let blob = new Blob([raw]);
      if (method === 8) blob = await new Response(blob.stream().pipeThrough(new DecompressionStream("deflate-raw"))).blob();
      else if (method !== 0) continue;
      out.push(new File([blob], name));
    }
    return out;
  };
  // Adds what's in the file; anything with the same id is replaced by the file's copy. Nothing else is removed.
  window.shotRestore = async (file) => {
    await ready;
    const head = new Uint8Array(await file.slice(0, 2).arrayBuffer());
    if (head[0] === 0x50 && head[1] === 0x4b) { // a .zip: restore every backup inside it
      let t = { photos: 0, cities: 0, images: 0 };
      for (const f of await unzip(file)) { if (!/\.json$/i.test(f.name) || /^__MACOSX|\/\._/.test(f.name)) continue; const r = await window.shotRestore(f); t.photos += r.photos; t.cities = Math.max(t.cities, r.cities); t.images += r.images; }
      if (!t.photos) throw new Error("No Shotinerary backup inside that zip.");
      return t;
    }
    const data = JSON.parse(await file.text());
    if (!data || data.app !== "shotinerary" || !Array.isArray(data.photos)) throw new Error("This isn't a Shotinerary backup file.");
    let nb = 0;
    for (const [id, u] of Object.entries(data.blobs || {})) { if (blobs.has(id)) continue; const b = await fromDataUrl(u); await tx("blobs", "readwrite", (s) => s.put(b, id)); blobs.set(id, b); nb++; }
    for (const c of data.cities || []) { const { id, ...v } = c; await put("cities", id, v); coll("cities")[id] = v; }
    for (const p of data.photos) { const { id, ...v } = p; await put("photos", id, v); coll("photos")[id] = v; }
    emit("cities"); emit("photos");
    return { photos: data.photos.length, cities: (data.cities || []).length, images: nb };
  };
  // ---------- Share a city with a friend (a one-off copy: no accounts, no server, no live sync) ----------
  const NO_PHOTO = { fullId: null, thumbId: null, noPhoto: true, w: 4, h: 3, credit: null };
  const PRIVATE = ["bytes", "sha", "dhash", "suggest", "whenSuggest", "shot", "exif", "findTried", "goTried"]; // file details that mean nothing on another phone, and your own ticks (they start fresh)
  // The note that goes with the file, so a friend without the app knows what to do
  window.shotShareText = (name) => { const link = location.origin + location.pathname.replace(/index\.html$/, ""); return `Here are my ${name} photo spots in Shotinerary, with photos.\n1. Save the attached file: tap it, tap the Share button, then Save to Files.\n2. Open ${link} in Safari (free, no sign-up). At the bottom, tap Settings, then "Open a Shared City…", then "Choose a file…", and pick the file (it's usually in Downloads).`; };
  window.shotShareCity = async (cityId, opts = {}) => {
    await ready;
    const c = coll("cities")[cityId]; if (!c) throw new Error("That city isn't here any more.");
    const photos = Object.entries(coll("photos")).filter(([, v]) => v.cityId === cityId).map(([id, v]) => { const o = { id, ...v }; PRIVATE.forEach((k) => delete o[k]); delete o.ref; if (!opts.photos || v.ref) Object.assign(o, NO_PHOTO); return o; }); // Jamie: reference photos never leave the phone
    const { trip, tz, country, name } = c;
    const out = { app: "shotinerary", kind: "city", format: 1, from: (opts.from || "").trim().slice(0, 40), created: new Date().toISOString(), city: { name, country: country || "", tz: tz || null, trip: trip || null }, photos, blobs: {} };
    if (opts.photos) for (const id of new Set(photos.flatMap((p) => [p.fullId, p.thumbId]).filter(Boolean))) { const b = blobs.get(id); if (b) out.blobs[id] = await toDataUrl(b); }
    const safe = (s) => s.replace(/[\\/:*?"<>|]+/g, " ").trim();
    const file = new File([JSON.stringify(out)], safe(`${name}${out.from ? " from " + out.from : ""} (Shotinerary).json`), { type: "application/json" });
    if (opts.dryRun) return { file, data: out, size: file.size, photos: photos.length };
    if (navigator.canShare && navigator.canShare({ files: [file] })) {
      try { await navigator.share({ files: [file], title: `${name} in Shotinerary`, text: window.shotShareText(name) }); return { shared: true, photos: photos.length }; }
      catch (e) { if (e && e.name === "AbortError") return { cancelled: true }; }
    }
    const a = document.createElement("a"); a.href = URL.createObjectURL(file); a.download = file.name; document.body.appendChild(a); a.click(); setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 5000);
    return { downloaded: true, photos: photos.length };
  };
  // Share as a link (spots only): the whole list rides inside the link, so no server is needed.
  const b64u = (u8) => { let s = ""; for (let i = 0; i < u8.length; i += 8192) s += String.fromCharCode(...u8.subarray(i, i + 8192)); return btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, ""); };
  const unb64u = (s) => Uint8Array.from(atob(s.replace(/-/g, "+").replace(/_/g, "/")), (c) => c.charCodeAt(0));
  const squeeze = async (obj) => b64u(new Uint8Array(await new Response(new Blob([JSON.stringify(obj)]).stream().pipeThrough(new CompressionStream("deflate-raw"))).arrayBuffer()));
  const unsqueeze = async (s) => JSON.parse(await new Response(new Blob([unb64u(s)]).stream().pipeThrough(new DecompressionStream("deflate-raw"))).text());
  const appLink = () => location.origin + location.pathname.replace(/index\.html$/, "");
  window.shotShareLinkUrl = async (cityId, from) => {
    const { data } = await window.shotShareCity(cityId, { photos: false, from, dryRun: true });
    data.photos = data.photos.map((p) => { const o = { ...p }; ["fullId", "thumbId", "noPhoto", "w", "h", "createdAt", "name", "cityId", "camApprox", "locSource"].forEach((k) => delete o[k]); return o; });
    delete data.blobs; return appLink() + "#share=" + await squeeze(data);
  };
  window.shotShareLink = async (cityId, from) => {
    const url = await window.shotShareLinkUrl(cityId, from), name = (coll("cities")[cityId] || {}).name || "";
    const text = `Here are my ${name} photo spots in Shotinerary. Tap to open them (free, no sign-up):\n${url}\n\nGet Shotinerary free: ${appLink()}`;
    if (navigator.share) { try { await navigator.share({ text }); return { shared: true, url }; } catch (e) { if (e && e.name === "AbortError") return { cancelled: true }; } }
    try { await navigator.clipboard.writeText(text); return { copied: true, url }; } catch { return { failed: true, url }; }
  };
  // A shared link (or just its #share=… part) -> the shared city, or null
  window.shotReadShareLink = async (s) => {
    const m = /#share=([A-Za-z0-9_-]+)/.exec(String(s || "")); if (!m) return null;
    try { const d = await unsqueeze(m[1]); return d && d.app === "shotinerary" && d.kind === "city" && d.city && Array.isArray(d.photos) ? d : null; } catch { return null; }
  };
  // Reads a file; returns the shared city inside it, or null if it's something else (a backup).
  window.shotReadShare = async (file) => {
    if (file.size < 2) return null;
    const head = new Uint8Array(await file.slice(0, 2).arrayBuffer()); if (head[0] === 0x50 && head[1] === 0x4b) return null;
    let d; try { d = JSON.parse(await file.text()); } catch { return null; }
    return d && d.app === "shotinerary" && d.kind === "city" && d.city && Array.isArray(d.photos) ? d : null;
  };
  // Brings a shared city in. mode "separate": a new city "<City> · from <name>". mode "add": adds the places to intoId.
  // Never replaces or removes anything already here. Everything gets new ids, so nothing on this phone can be overwritten.
  window.shotImportCity = async (d, mode, intoId) => {
    await ready;
    for (const [id, u] of Object.entries(d.blobs || {})) { if (blobs.has(id)) continue; const b = await fromDataUrl(u); await tx("blobs", "readwrite", (s) => s.put(b, id)); blobs.set(id, b); }
    const map = {}; d.photos.forEach((p) => { map[p.id] = newId(); });
    const swap = (v) => v == null ? v : JSON.parse(Object.entries(map).reduce((s, [a, b]) => s.split(a).join(b), JSON.stringify(v)));
    let cityId = intoId, added = 0, same = 0;
    const cities = coll("cities");
    if (mode === "add") {
      if (!cities[cityId]) throw new Error("That city isn't here any more.");
      const tgt = cities[cityId]; if (!tgt.tz && d.city.tz) { tgt.tz = d.city.tz; await put("cities", cityId, tgt); }
    } else {
      cityId = newId(); const base = `${d.city.name}${d.from ? " · from " + d.from : " · shared"}`;
      let nm = base, i = 2; const taken = new Set(Object.values(cities).map((c) => (c.name || "").toLowerCase())); while (taken.has(nm.toLowerCase())) nm = `${base} (${i++})`;
      const v = { name: nm, country: d.city.country || "", createdAt: new Date().toISOString(), sharedFrom: d.from || "", sharedAt: d.created || "" };
      if (d.city.tz) v.tz = d.city.tz; if (d.city.trip) v.trip = swap(d.city.trip);
      await put("cities", cityId, v); cities[cityId] = v;
    }
    const mine = Object.values(coll("photos")).filter((p) => p.cityId === cityId);
    // A place you already have is skipped unless it brings a new photo of it.
    const sk = (p) => (p.spot || p.placeName || "").trim().toLowerCase(), have = {};
    for (const p of mine) { const k = sk(p); if (k) (have[k] = have[k] || new Set()).add(p.fullId || ""); }
    for (const p of d.photos) {
      const { id, ...v } = p;
      const o = swap({ ...v, cityId }); o.sharedFrom = d.from || "";
      if (!o.fullId || !blobs.has(o.fullId)) Object.assign(o, NO_PHOTO);
      const k = sk(o); if (mode === "add" && k && have[k] && (!o.fullId || have[k].has(o.fullId))) { same++; continue; }
      await put("photos", map[id], o); coll("photos")[map[id]] = o; added++;
    }
    emit("cities"); emit("photos");
    return { cityId, added, same };
  };
  window.shotLastBackup = () => { try { return localStorage.getItem("shot.lastBackup"); } catch { return null; } };

  // ---------- Works offline, and updates itself ----------
  if ("serviceWorker" in navigator && (location.protocol === "https:" || location.hostname === "localhost")) {
    window.addEventListener("load", async () => {
      try {
        const reg = await navigator.serviceWorker.register("sw.js");
        const offer = (w) => { if (!w || !navigator.serviceWorker.controller) return; window.shotOfferUpdate && window.shotOfferUpdate(() => w.postMessage("skipWaiting")); };
        // Opening the app with a new version already downloaded: switch to it straight away (your data is never touched)
        if (reg.waiting && navigator.serviceWorker.controller) reg.waiting.postMessage("skipWaiting");
        reg.addEventListener("updatefound", () => { const w = reg.installing; if (w) w.addEventListener("statechange", () => { if (w.state === "installed") offer(w); }); });
        let reloaded = false; navigator.serviceWorker.addEventListener("controllerchange", () => { if (reloaded) return; reloaded = true; location.reload(); });
        document.addEventListener("visibilitychange", () => { if (document.visibilityState === "visible") reg.update().catch(() => {}); });
      } catch {}
    });
  }
})();
