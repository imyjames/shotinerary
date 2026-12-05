// Shotinerary server, step 1: "Find photo spots" runs here instead of on the phone.
// The phone starts a search and gets an id back. The search keeps going if the phone locks;
// the phone asks for the answer whenever it's back (action "status").
//
// Supabase stops any one run after 150 seconds on the Free plan, and a search can take 1 to 3 minutes.
// So the work happens in steps: each step streams for up to STEP_MS, keeps every finished piece,
// and if time runs out it stops at a clean point (just before its last web search) and the next step
// carries on from there, the same way the API resumes a paused turn.
//
// Secrets (set in Supabase, never in the app or in chat): ANTHROPIC_API_KEY.
// SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are provided by Supabase automatically.
import Anthropic from "npm:@anthropic-ai/sdk@^0.136.0";
import { createClient } from "npm:@supabase/supabase-js@2";

const MODEL = "claude-opus-5-5";
const STEP_MS = Number(Deno.env.get("STEP_MS") || 115_000);          // stop streaming well before Supabase's 150 s limit
const MAX_STEPS = 10;              // a search that needs more than this is stopped
const DAILY_LIMIT = Number(Deno.env.get("DAILY_LIMIT") || 60);          // searches per 24 hours, across everyone (Jamie, 4 Dec 2026: 60 for the friends test; was 200; the US$20 monthly cap still stops all spending)
const PHONE_DAILY = Number(Deno.env.get("PHONE_DAILY") || 10);         // searches per 24 hours from one phone, so one keen tester can't use up everyone's (Jamie, 4 Dec 2026)
const MONTHLY_CAP = Number(Deno.env.get("MONTHLY_CAP_USD") || 20);      // US dollars of AI use per calendar month
const STALE_MS = Number(Deno.env.get("STALE_MS") || 60_000);       // a running search with no heartbeat for this long has lost its step: start the next one
const BEAT_MS = Number(Deno.env.get("BEAT_MS") || 10_000);         // a running step says "still alive" this often, even while the AI thinks silently
const ASK_DAILY = Number(Deno.env.get("ASK_DAILY") || 300);           // quick photo questions (Find this spot) per 24 hours, across everyone
// Owner devices (Jamie, 4 Dec 2026: "I need access, but I do not want others abusing it"): Jamie's own phone and Mac hold a private
// owner code (set once from a private link). They skip the daily limits; the monthly dollar cap still applies to everyone.
// Only the code's fingerprint (SHA-256) is kept here, so the code itself never appears in this public repository.
const OWNER_SHA256 = Deno.env.get("OWNER_SHA256") || "2be2e0a03ac11e9ba590db03f5a23ccd2c62a944ec632494f587865c12e2d71e";
const PHONE_ASK_DAILY = Number(Deno.env.get("PHONE_ASK_DAILY") || 30); // quick photo questions per 24 hours from one phone
const ASK_MS = Number(Deno.env.get("ASK_MS") || 135_000);           // a quick question must answer within one run
const CACHE_DAYS = Number(Deno.env.get("CACHE_DAYS") || 365);        // a city's saved search is shared for this long, then searched fresh
const BLOCKED = ["locationscout.net", "500px.com"]; // Jamie's rule: never use competing photo-spot sites
// Extra source (Jamie, 3 Dec 2026): National Geographic is only an addition, to find more spots or confirm locations;
// the search otherwise stays exactly as before. Facts only; never its words, photos, name or links in the app.
// Added here on the server so every web search gets it without changing the app.
const SOURCES = "Also check National Geographic's travel and photography articles (nationalgeographic.com) as an extra source, on top of everything above: use them to find more spots and to confirm where spots are. Keep using the photography guides and photographers' blogs exactly as before; this doesn't change how you weigh them, the photographer's taste or the rules above. Take only facts from National Geographic (the place, where to stand, the best time or season), never copy their wording, and don't name or link them in your answer.";
const withSources = (prompt: string) => prompt + "\n" + SOURCES;

const db = createClient(Deno.env.get("SUPABASE_URL")!, (Deno.env.get("SUPABASE_SERVICE_ROLE_KEY") || Deno.env.get("SUPABASE_SECRET_KEY"))!, { auth: { persistSession: false } });
const ai = new Anthropic({ apiKey: Deno.env.get("ANTHROPIC_API_KEY") });
// When this worker started. Supabase stops a worker 150 s after it starts, and a worker can be reused for a later
// request, so a step can have much less than 150 s left (Tokyo, 1 Dec 2026). Each step plans around the worker's age.
const BOOT = Date.now();
const WORKER_MS = Number(Deno.env.get("WORKER_MS") || 140_000);
const SELF = `${Deno.env.get("SUPABASE_URL")}/functions/v1/find-spots`;

const cors = {
  "access-control-allow-origin": "*",
  "access-control-allow-headers": "authorization, apikey, content-type, x-client-info",
  "access-control-allow-methods": "POST, OPTIONS",
};
const reply = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { ...cors, "content-type": "application/json" } });
// deno-lint-ignore no-explicit-any
const later = (p: Promise<unknown>) => { try { (globalThis as any).EdgeRuntime.waitUntil(p); } catch { p.catch(() => {}); } };

// deno-lint-ignore no-explicit-any
type Block = any;

// Where a cut-off step can safely carry on from: everything before the last web search call, plus that call itself
// (its result is dropped, so the API runs that search again and continues). The conversation has to end on a call:
// ending on a result counts as "prefill", which the model refuses. Calls whose search runs code need the same
// workspace (container) to carry on in, so it's saved with the search and sent again (1 Dec 2026).
// Nothing half-written is ever kept: only blocks that finished streaming are in `done`.
// Only calls the AI made itself count (no `caller`): a web search started from inside a code run can't be carried on
// without that run's workspace, which isn't always reported before a cut (Antwerpen, 1 Dec 2026). Ending on the code
// run's own call makes the API run that code again, searches included.
function resumePoint(done: Block[]): Block[] {
  for (let i = done.length - 1; i >= 0; i--) if (done[i].type === "server_tool_use" && !done[i].caller) return done.slice(0, i + 1);
  return [];
}

// When a step is cut, everything the AI finished is kept and it is asked to carry on (a new turn, so it isn't "prefill").
const CONTINUE = "(Note from the Shotinerary server, not from the photographer: the connection timed out in the middle of your reply, so your work so far is above. Please carry on with the same task from where you left off. If you had started writing the JSON answer, continue it from the very next character without repeating anything.)";

// Where a cut step can carry on from: the longest run of finished pieces in which every call has its result (a call
// waiting for its result can't be carried on), plus any half-written text. It must end on writing or a result, not on
// thinking. Returns the new pieces to keep, or null when nothing new can be kept that way (then resumePoint is used).
// Before 2 Dec 2026 only writing was kept, so a search cut while working through results redid its searches each step.
function carryPoint(prior: Block[], done: Block[], live: Block[]): Block[] | null {
  const all = prior.concat(done), open = new Set<string>();
  let end = -1;
  for (let i = 0; i < all.length; i++) {
    const b = all[i];
    if (b.type === "server_tool_use") open.add(b.id);
    else if (b.tool_use_id) open.delete(b.tool_use_id);
    if (!open.size && i >= prior.length - 1) end = i;  // the kept work itself counts as a clean point
  }
  const half = live.find((b) => b && b.type === "text" && b.text && !done.includes(b));
  if (end < prior.length - 1) return null;
  const keep = done.slice(0, end - prior.length + 1);
  if (half && end === all.length - 1) keep.push({ type: "text", text: half.text });
  while (keep.length && keep[keep.length - 1].type === "thinking") keep.pop();
  return keep.length ? keep : null;
}

// The answer is the last JSON object in the reply text (text before it may be notes from the search).
function parseAnswer(blocks: Block[]) {
  const text = blocks.filter((b) => b.type === "text").map((b) => b.text || "").join("");
  for (let a = text.lastIndexOf('{"'); a >= 0; a = a > 0 ? text.lastIndexOf('{"', a - 1) : -1) {
    try { const v = JSON.parse(text.slice(a, text.lastIndexOf("}") + 1)); if (v && typeof v === "object") return v; } catch { /* try an earlier { */ }
  }
  const a = text.indexOf("{"), z = text.lastIndexOf("}");
  try { return JSON.parse(text.slice(a, z + 1)); } catch { return null; }
}

// Spots as they're found (Jamie, 2 Dec 2026): every spot the AI has finished writing so far, so the phone can show them
// one by one while it writes the rest. Only whole spots count; a half-written one waits for the next look.
function partialSpots(text: string): Block[] {
  let b = -1; for (const m of text.matchAll(/\{\s*"spots"\s*:\s*\[/g)) b = m.index! + m[0].length - 1;
  if (b < 0) return [];
  const out: Block[] = [];
  let depth = 0, str = false, esc = false, from = -1;
  for (let i = b + 1; i < text.length; i++) {
    const ch = text[i];
    if (str) { if (esc) esc = false; else if (ch === "\\") esc = true; else if (ch === '"') str = false; continue; }
    if (ch === '"') str = true;
    else if (ch === "{") { if (!depth++) from = i; }
    else if (ch === "}") { if (depth && !--depth) { try { out.push(JSON.parse(text.slice(from, i + 1))); } catch { /* skip */ } } }
    else if (ch === "]" && !depth) break;
  }
  return out;
}
const textOf = (blocks: Block[]) => blocks.filter((b) => b && b.type === "text").map((b) => b.text || "").join("");

// A city's identity for shared saved searches: "name|country|state", lower case, no accents or punctuation.
// The app sends it (placeKey in index.html, which also turns other names like "NYC" into the city's own name).
// Older apps don't, so it's made from the city and country they send, with no state.
const fold = (t: unknown) => String(t ?? "").normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase().replace(/\([^)]*\)/g, " ").replace(/[^a-z0-9]+/g, " ").replace(/^(the )/, "").trim();
function placeOf(b: Block): string {
  if (typeof b.place === "string" && b.place.split("|").length === 3 && b.place.length <= 300) return b.place.split("|").map(fold).join("|");
  return fold(b.city) + "|" + fold(b.country) + "|";
}
// Same city and country, and the same state when both know it (a search saved before states were sent matches either)
function looseSame(a: string, b: string): boolean {
  const [an, ac, ar] = a.split("|"), [bn, bc, br] = b.split("|");
  return !!an && an === bn && ac === bc && (!ar || !br || ar === br);
}

// Claude Opus 5.5: $4 per million tokens in, $20 out, cache reads $0.20; web searches $10 per thousand.
function costOf(u: Block) {
  return ((u.input_tokens || 0) + (u.cache_creation_input_tokens || 0)) * 4e-6 + (u.cache_read_input_tokens || 0) * 0.2e-6
    + (u.output_tokens || 0) * 20e-6 + ((u.server_tool_use || {}).web_search_requests || 0) * 0.01;
}

// Quick first spots (Jamie, 4 Dec 2026: "user will get frustrated"): a new city's deep search reads the web for about
// 2 minutes and writes every spot at the very end. So alongside it, a fast look without the web lists the few best spots
// (about 20 to 30 s) and the phone shows them while it waits. It's only a preview: the deep search runs exactly as before
// and knows nothing of it, and its finished list is the result, in its own order (Jamie: "I love what the results have
// been giving, I don't want to lose that"). If the quick look fails or is slow, nothing changes.
const QUICK_MS = Number(Deno.env.get("QUICK_MS") || 40_000);
const QUICK_ASK = "Don't search the web this time: this is a quick first look while the full search runs. From what you already know, give only the 5 to 8 best spots from the list you'd give: the standout shots photographers rate highest here that suit this photographer's taste and everything asked above, and only ones you're completely sure of (the place and where to stand). Best first. The full search will give the complete list.";
async function quickSpots(id: string, prompt: string, effort: string) {
  const ctl = new AbortController(); const timer = setTimeout(() => ctl.abort(), QUICK_MS); const t0 = Date.now();
  try {
    const text = prompt.split("\n").filter((l) => !/^Use web search first:/.test(l)).join("\n") + "\n" + QUICK_ASK;
    const msg: Block = await ai.beta.messages.create({ model: MODEL, max_tokens: 8000, thinking: { type: "adaptive" }, output_config: { effort: "low" },
      betas: ["server-side-fallback-2026-07-01"], fallbacks: "default", messages: [{ role: "user", content: [{ type: "text", text }] }] } as Block, { signal: ctl.signal });
    const answer = parseAnswer(msg.content || []);
    const quick = (answer && Array.isArray(answer.spots) ? answer.spots : []).filter((x: Block) => x && x.spot_name).slice(0, 8);
    const cost = costOf(msg.usage || {});
    console.log("quick spots", id, quick.length, Date.now() - t0, "ms", effort);
    // Saved without touching the deep search's own fields (its cost is added when it finishes); shown only if it hasn't started writing
    await db.from("searches").update({ quick: { spots: quick, cost } }).eq("id", id);
    if (quick.length) await db.from("searches").update({ partial: quick }).eq("id", id).eq("status", "running").is("partial", null);
  } catch (e) { console.log("quick spots skipped", id, Date.now() - t0, "ms", String((e as Block)?.message || e).slice(0, 200)); }
  clearTimeout(timer);
}

async function runStep(id: string) {
  const { data: row } = await db.from("searches").select("*").eq("id", id).single();
  if (!row || row.status !== "running") return;
  if (row.steps >= MAX_STEPS) {
    await db.from("searches").update({ status: "error", error: "too_long", updated_at: new Date().toISOString() }).eq("id", id);
    return;
  }
  // Claim this step, so two runs never work on the same search at once.
  const { data: claimed } = await db.from("searches").update({ steps: row.steps + 1, updated_at: new Date().toISOString() })
    .eq("id", id).eq("steps", row.steps).eq("status", "running").select("id");
  if (!claimed || !claimed.length) return;

  const t0 = Date.now(); let events = 0;
  console.log("step start", id, "step", row.steps + 1);
  const prior: Block[] = row.blocks || [];
  const messages: Block[] = [{ role: "user", content: [{ type: "text", text: row.web ? withSources(row.prompt) : row.prompt }] }];
  // Kept work is the AI's reply so far; a "_continue" mark means it was cut while writing and was asked to carry on.
  let seg: Block[] = [];
  for (const b of prior) {
    if (b.type === "_continue") { messages.push({ role: "assistant", content: seg }, { role: "user", content: [{ type: "text", text: CONTINUE }] }); seg = []; }
    else seg.push(b);
  }
  if (seg.length) messages.push({ role: "assistant", content: seg });
  const tools = row.web ? [{ type: "web_search_20260209", name: "web_search", max_uses: 6, blocked_domains: BLOCKED }] : undefined;

  const ctl = new AbortController();
  const budget = Math.max(20_000, Math.min(STEP_MS, WORKER_MS - (t0 - BOOT)));
  const timer = setTimeout(() => ctl.abort(), budget);
  const live: Block[] = [];   // blocks of this step, as they stream
  const done: Block[] = [];   // blocks of this step that finished
  const usage: Block = {};
  let stop: string | null = null;
  let cut = false;
  let container: string | null = row.container || null;
  // Spots finished so far (this step's writing joins on to what earlier steps wrote), saved as soon as a new one is complete.
  const priorText = textOf(prior);
  let shown = 0, lastShow = 0, waiting = false;  // counted from 0: what's on show may be the quick first spots, not this search's own
  const showSpots = () => {
    if (Date.now() - lastShow < 1500) { if (!waiting) { waiting = true; setTimeout(() => { waiting = false; showSpots(); }, 1600); } return; }
    const now = textOf(live.filter((b) => b && b.type === "text"));
    const spots = partialSpots(priorText + now);
    if (spots.length <= shown) return;
    shown = spots.length; lastShow = Date.now();
    beating = beating.then(() => save({ partial: spots })).then(() => {}, () => {});
  };
  // Only this step writes: if a newer step has taken over, this one's saves are ignored.
  // v178: and only while it's running, so a search the person stopped is never turned into a finished (shared) list.
  const save = (patch: Record<string, unknown>) => db.from("searches").update({ ...patch, updated_at: new Date().toISOString() }).eq("id", id).eq("steps", row.steps + 1).eq("status", "running");
  let halted = false;  // the person tapped Stop: end this step now and spend no more on it
  // A short diary of the last few steps (one line each), for diagnosing.
  const n = row.steps + 1;
  const diary = (text: string) => (row.note || "").split("\n").filter((l: string) => l && !l.startsWith(`step ${n} `) && !l.startsWith(`step ${n}:`)).concat(text).slice(-8).join("\n");
  // Heartbeat: the AI can think for a minute or more without sending anything, so say "still alive" on a timer.
  // While the AI is writing, the heartbeat also saves what it has written, so even a step stopped without warning loses little.
  let beating: Promise<unknown> = Promise.resolve();
  const startNote = `start ${n}: worker ${Math.round((t0 - BOOT) / 1000)} s old, ${Math.round(budget / 1000)} s to work`;
  row.note = diary(startNote);
  const beat = setInterval(() => {
    db.from("searches").select("status").eq("id", id).single().then(({ data }) => { if (data && data.status !== "running" && !halted) { halted = true; console.log("stopped by the person", id); ctl.abort(); } }, () => {});
    const w = carryPoint(prior, done, live);
    const note = diary(`step ${n}: ${Date.now() - t0} ms, ${events} events, ${done.length} blocks done, last ${live.length ? live[live.length - 1]?.type + "/" + (live[live.length - 1]?.name || "") : "-"}`);
    beating = beating.then(() => save(w ? { note, blocks: prior.concat(w, [{ type: "_continue" }]), container } : { note })).then(() => {}, () => {});
  }, BEAT_MS);

  try {
    const stream = await ai.beta.messages.create({
      model: MODEL, max_tokens: 32000,
      thinking: { type: "adaptive" }, output_config: { effort: row.effort || "medium" },
      ...(tools ? { tools } : {}),
      ...(row.container ? { container: row.container } : {}),  // the search's own workspace, so a later step can carry on in it
      betas: ["server-side-fallback-2026-07-01"], fallbacks: "default",
      messages, stream: true,
    } as Block, { signal: ctl.signal });
    console.log("stream open", id, Date.now() - t0, "ms");
    for await (const ev of stream as AsyncIterable<Block>) {
      if (!events++) console.log("first event", id, ev.type, Date.now() - t0, "ms");
      if (ev.type === "message_start") { Object.assign(usage, ev.message?.usage || {}); if (ev.message?.container?.id) container = ev.message.container.id; }
      else if (ev.type === "content_block_start") { const b = { ...ev.content_block }; if (b.type === "server_tool_use" || b.type === "tool_use") b._json = ""; live[ev.index] = b; }
      else if (ev.type === "content_block_delta") {
        const b = live[ev.index], d = ev.delta || {}; if (!b) continue;
        if (d.type === "text_delta") { b.text = (b.text || "") + d.text; if (d.text.includes("}")) showSpots(); }
        else if (d.type === "thinking_delta") b.thinking = (b.thinking || "") + d.thinking;
        else if (d.type === "signature_delta") b.signature = (b.signature || "") + d.signature;
        else if (d.type === "input_json_delta") b._json += d.partial_json;
        else if (d.type === "citations_delta") (b.citations = b.citations || []).push(d.citation);
      } else if (ev.type === "content_block_stop") {
        const b = live[ev.index]; if (!b) continue;
        if ("_json" in b) { try { b.input = b._json ? JSON.parse(b._json) : (b.input || {}); } catch { /* keep as is */ } delete b._json; }
        done.push(b);
        if (b.type === "text") { lastShow = 0; showSpots(); }
        // Save progress at each of the AI's own calls, so a step that is stopped without warning loses nothing.
        if (b.type === "server_tool_use" && !b.caller) { const k = prior.concat(done); beating = beating.then(() => save({ blocks: k, container })).then(() => {}, () => {}); }
      } else if (ev.type === "message_delta") { if (ev.delta?.stop_reason) stop = ev.delta.stop_reason; if (ev.delta?.container?.id) container = ev.delta.container.id; Object.assign(usage, ev.usage || {}); }
    }
  } catch (e) {
    clearInterval(beat); await beating;
    save({ note: diary(`step ${row.steps + 1} stream ended at ${Date.now() - t0} ms: ${String((e as Block)?.message || e).slice(0, 150)}`) }).then(() => {}, () => {});
    console.log("stream ended with error", id, Date.now() - t0, "ms", events, "events", String((e as Block)?.message || e).slice(0, 300));
    if (ctl.signal.aborted) cut = true;
    else {
      clearTimeout(timer);
      const msg = String((e as Block)?.message || e);
      const status = (e as Block)?.status || 0;
      const code = status === 401 || status === 403 ? "server_key" : /credit|balance|billing/i.test(msg) ? "no_credit"
        : status === 429 || status === 529 || status >= 500 ? "busy" : /web.?search/i.test(msg) ? "no_web_search" : "api_error";
      if (code === "no_web_search" && row.web) { // carry on without the web, once
        await save({ web: false, blocks: [], steps: 0, container: null, partial: null });
        later(runStep(id));
        return;
      }
      // Never give up on the first hiccup (Jamie: "when it is public, this can't happen").
      // A busy or dropped AI: try the same step again once, after a short wait.
      if (code === "busy" && !(row.retries || "").includes("busy")) {
        await save({ steps: row.steps, retries: (row.retries || "") + " busy" });
        await new Promise((r) => setTimeout(r, 8000));
        later(runStep(id));
        return;
      }
      // A carried-on search the API won't accept: start the search over from the beginning, once.
      if (prior.length && code === "api_error" && !(row.retries || "").includes("restarted")) {
        console.log("restarting search", id, msg.slice(0, 200));
        await save({ blocks: [], steps: 0, container: null, partial: null, retries: (row.retries || "") + " restarted" });
        later(runStep(id));
        return;
      }
      await save({ status: "error", error: code, detail: msg.slice(0, 500), cost: Number(row.cost) + costOf(usage) });
      return;
    }
  }
  clearTimeout(timer); clearInterval(beat); await beating;
  if (!stop) cut = true; // the stream stopped without finishing (time limit or dropped connection): carry on from the last clean point
  console.log("step end", id, Date.now() - t0, "ms", events, "events", "stop", stop, "cut", cut, "blocks", done.length);
  const counted = (usage.server_tool_use || {}).web_search_requests || 0;
  const calls = done.filter((b) => b.type === "server_tool_use" && b.name === "web_search").length;
  const searches = row.searches + Math.max(counted, calls);
  const cost = Number(row.cost) + costOf(usage);
  // Stopped: record what this step cost (for the monthly spend cap) and do nothing more
  if (halted) { const { data: q0 } = await db.from("searches").select("quick").eq("id", id).single(); await db.from("searches").update({ searches, cost: cost + Number(q0?.quick?.cost || 0), updated_at: new Date().toISOString() }).eq("id", id); return; }

  if (cut || stop === "pause_turn") {
    // Carry on in a fresh step from the last clean point.
    const writing = stop === "pause_turn" ? null : carryPoint(prior, done, live);
    const keep = stop === "pause_turn" ? prior.concat(done) : writing ? prior.concat(writing, [{ type: "_continue" }]) : prior.concat(resumePoint(done));
    // No clean point reached this step (it spent the whole step thinking). A step can be short when its worker is old,
    // so allow one more try; a second step with nothing to keep means it's truly too long.
    if (keep.length === prior.length) {
      if (((row.retries || "").match(/stuck/g) || []).length >= 2) { await save({ status: "error", error: "too_long", searches, cost }); return; }
      await save({ retries: (row.retries || "") + " stuck", searches, cost });
      later(fetch(SELF, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ action: "step", id }) }));
      return;
    }
    const size = JSON.stringify(keep).length;
    await save({ note: diary(`step ${row.steps + 1} cut at ${Date.now() - t0} ms: keeping ${keep.length} blocks, ${size} chars`) });
    const { error: saveErr } = await save({ blocks: keep, searches, cost, container });
    if (saveErr) await save({ note: diary(`step ${row.steps + 1} could not save ${size} chars: ${String(saveErr.message || saveErr).slice(0, 200)}`) });
    later(fetch(SELF, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ action: "step", id }) }));
    return;
  }
  if (stop === "refusal") {
    // A carried-on search that is turned down: start it over once from the beginning before giving up.
    if (prior.length && !(row.retries || "").includes("restarted")) {
      await save({ blocks: [], steps: 0, container: null, partial: null, searches, cost, retries: (row.retries || "") + " restarted", note: diary(`step ${n} turned down after carrying on: restarting`) });
      later(fetch(SELF, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ action: "step", id }) }));
      return;
    }
    await save({ status: "error", error: "refused", searches, cost }); return;
  }
  const all = prior.concat(done);
  let answer = parseAnswer(all);
  // A reply that was cut and carried on can come back joined badly (Tampa, 4 Dec 2026: invalid_json after a cut while
  // writing). Before giving up, try the newest writing on its own (it may have started the answer again), then keep every
  // whole spot that was written.
  if (!answer || !Array.isArray(answer.spots)) {
    const last = all.map((b, i) => b.type === "_continue" ? i : -1).filter((i) => i >= 0).pop() ?? -1;
    const after = parseAnswer(all.slice(last + 1));
    if (after && Array.isArray(after.spots) && after.spots.length) answer = after;
    else {
      const a = partialSpots(textOf(all)), b2 = partialSpots(textOf(all.slice(last + 1)));
      const spots = a.length >= b2.length ? a : b2;
      if (spots.length) { answer = { spots }; console.log("salvaged spots", id, spots.length); }
    }
  }
  if (!answer) { await save({ status: "error", error: stop === "max_tokens" ? "too_long" : "invalid_json", searches, cost }); return; }
  // For checking the trusted sources: how many web results came from National Geographic.
  const urls = all.filter((b) => b && b.type === "web_search_tool_result" && Array.isArray(b.content)).flatMap((b) => b.content.map((r: Block) => String(r.url || "")));
  const natgeo = urls.filter((u) => /nationalgeographic\.com/i.test(u)).length;
  const { data: q } = await db.from("searches").select("quick").eq("id", id).single();  // the quick first spots' cost, if they ran
  await save({ status: "done", result: answer, blocks: [], searches, cost: cost + Number(q?.quick?.cost || 0), note: diary(`done: ${urls.length} web results, ${natgeo} from National Geographic`) });
}

Deno.serve(async (req) => {
  if (req.method === "OPTIONS") return new Response("ok", { headers: cors });
  if (req.method !== "POST") return reply({ error: "post_only" }, 405);
  let body: Block = {};
  try { body = await req.json(); } catch { return reply({ error: "bad_request" }, 400); }

  // Spending guards, so nobody can run up the bill: a daily count per kind of request, and one monthly dollar cap for everything.
  // Each phone sends a random id the app made for itself (no name, no account), so the server can also count per phone.
  const device = typeof body.device === "string" && /^[a-z0-9-]{8,64}$/i.test(body.device) ? body.device : null;
  const sha = async (t: string) => [...new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(t)))].map((b) => b.toString(16).padStart(2, "0")).join("");
  const owner = typeof body.owner === "string" && body.owner.length >= 20 && body.owner.length <= 100 && await sha(body.owner) === OWNER_SHA256;
  const overLimits = async (kind: string, limit: number, phoneLimit: number) => {
    if (owner) limit = phoneLimit = Infinity;
    const day = new Date(Date.now() - 864e5).toISOString();
    const { count } = owner ? { count: 0 } : await db.from("searches").select("id", { count: "exact", head: true }).eq("kind", kind).gte("created_at", day);
    if ((count || 0) >= limit) return "daily_limit";
    if (device && !owner) {
      const { count: mine } = await db.from("searches").select("id", { count: "exact", head: true }).eq("kind", kind).eq("device", device).gte("created_at", day);
      if ((mine || 0) >= phoneLimit) return "phone_limit";
    }
    const month = new Date(); month.setUTCDate(1); month.setUTCHours(0, 0, 0, 0);
    const { data: spent } = await db.from("searches").select("cost").gte("created_at", month.toISOString());
    if ((spent || []).reduce((a: number, r: Block) => a + Number(r.cost || 0), 0) >= MONTHLY_CAP) return "monthly_cap";
    return null;
  };

  // A quick question with up to two photos (Find this spot). Answered in one go; the photos are sent to the AI only, never stored.
  if (body.action === "ask") {
    const prompt = typeof body.prompt === "string" ? body.prompt : "";
    const images: string[] = Array.isArray(body.images) ? body.images.filter((x: unknown) => typeof x === "string") : [];
    if (!prompt || prompt.length > 20_000 || images.length > 2 || images.some((x) => x.length > 8_000_000)) return reply({ error: "bad_request" }, 400);
    const over = await overLimits("ask", ASK_DAILY, PHONE_ASK_DAILY); if (over) return reply({ error: over === "phone_limit" ? "daily_limit" : over }, 429);
    const { data: row } = await db.from("searches").insert({ kind: "ask", prompt: prompt.slice(0, 2000), status: "running", web: body.web === true, device }).select("id").single();
    // v169: a quick question can look a few facts up on the web (Before you go for one saved spot): at most 3 searches, so it stays quick
    const askTools = body.web === true ? [{ type: "web_search_20260209", name: "web_search", max_uses: 3, blocked_domains: BLOCKED }] : undefined;
    const content: Block[] = images.map((data) => ({ type: "image", source: { type: "base64", media_type: "image/jpeg", data } }));
    content.push({ type: "text", text: prompt });
    const ctl = new AbortController(); const timer = setTimeout(() => ctl.abort(), ASK_MS);
    let msg: Block = null, code = "", detail = "", askCost = 0;
    try {
      const msgs: Block[] = [{ role: "user", content }], all: Block[] = [];
      for (let turn = 0; turn < 3; turn++) {  // a web search turn can pause; let it carry on where it stopped
        const stream = ai.beta.messages.stream({ model: MODEL, max_tokens: 16000, thinking: { type: "adaptive" },
          ...(["low", "medium", "high"].includes(body.effort) ? { output_config: { effort: body.effort } } : {}),
          ...(askTools ? { tools: askTools } : {}),
          betas: ["server-side-fallback-2026-07-01"], fallbacks: "default", messages: msgs } as Block, { signal: ctl.signal });
        msg = await stream.finalMessage(); all.push(...(msg.content || [])); askCost += costOf(msg.usage || {});
        if (msg.stop_reason !== "pause_turn") break;
        msgs.push({ role: "assistant", content: msg.content });
      }
      if (msg) msg = { ...msg, content: all };
    } catch (e) {
      detail = String((e as Block)?.message || e); const status = (e as Block)?.status || 0;
      code = ctl.signal.aborted ? "too_long" : status === 401 || status === 403 ? "server_key" : /credit|balance|billing/i.test(detail) ? "no_credit"
        : status === 429 || status === 529 || status >= 500 ? "busy" : /image/i.test(detail) ? "image_rejected" : "api_error";
    }
    clearTimeout(timer);
    const cost = askCost;
    let result = null;
    if (msg && !code) { if (msg.stop_reason === "refusal") code = "refused"; else { result = parseAnswer(msg.content || []); if (!result) code = "invalid_json"; } }
    if (row) await db.from("searches").update({ status: code ? "error" : "done", error: code || null, detail: detail.slice(0, 500) || null, cost, result, updated_at: new Date().toISOString() }).eq("id", row.id);
    return reply(code ? { error: code } : { result, cost });
  }

  if (body.action === "start") {
    const prompt = typeof body.prompt === "string" ? body.prompt : "";
    if (!prompt || prompt.length > 20_000) return reply({ error: "bad_request" }, 400);
    // Shared search memory (Jamie, 1 Dec 2026): a city someone already searched (same subject, or none) in the last
    // few months opens straight away for everyone, free, and doesn't count toward the daily limit.
    // "Suggest more" (the app asks for the next-best spots) always searches fresh and is never shared.
    const more = /They've asked for more/.test(prompt);
    if (!more && body.web !== false && !body.fresh) {
      const norm = (v: unknown) => typeof v === "string" ? v.trim().toLowerCase() : "";
      const since = new Date(Date.now() - CACHE_DAYS * 864e5).toISOString();
      // v121 (Jamie, 2 Dec 2026): one city, many names. The app sends the city's identity (its world-list entry: name|country|state),
      // so "NYC", "New York" and "New York City" share one saved search, while New York State or Rome (Georgia) stay separate.
      const want = norm(body.want), place = placeOf(body);
      const same = (r: Block) => norm(r.want) === want && !/They've asked for more/.test(r.prompt || "")
        && (r.pv || 1) === (Number(body.pv) || 1);  // a list made by an older way of searching is searched fresh (v168: plain city lists too, for "Before you go")
      const pick = "id, city, country, want, prompt, pv, place";
      const base = () => db.from("searches").select(pick).eq("kind", "spots").eq("status", "done").eq("web", true).gte("created_at", since).not("result", "is", null);
      const [pn, pc] = place.split("|");  // folded: only letters, numbers and spaces, so no wildcards
      const { data: hits } = await base().like("place", `${pn}|${pc}|%`).order("created_at", { ascending: false }).limit(50);
      let hit = (hits || []).find((r: Block) => same(r) && r.place === place) || (hits || []).find((r: Block) => same(r) && looseSame(r.place, place));
      if (!hit) { // searches saved before v121 have no identity: match them on city and country, with or without accents and state
        const { data: old } = await base().is("place", null).order("created_at", { ascending: false }).limit(500);
        hit = (old || []).find((r: Block) => same(r) && looseSame(placeOf(r), place));
        if (hit && place.split("|")[2]) await db.from("searches").update({ place }).eq("id", hit.id).is("place", null);  // remember its identity from now on
      }
      if (hit) { console.log("shared result", hit.id, body.city); return reply({ id: hit.id, cached: true }); }
    }
    const over = await overLimits("spots", DAILY_LIMIT, PHONE_DAILY);
    if (over === "daily_limit" || over === "phone_limit") { // the count is over the last 24 hours, so a search frees up 24 hours after the oldest one in it
      let q = db.from("searches").select("created_at").eq("kind", "spots").gte("created_at", new Date(Date.now() - 864e5).toISOString());
      if (over === "phone_limit") q = q.eq("device", device);
      const { data: first } = await q.order("created_at", { ascending: true }).limit(1);
      const at = first && first[0] ? new Date(new Date(first[0].created_at).getTime() + 864e5).toISOString() : null;
      return reply({ error: "daily_limit", retry_at: at }, 429); }  // the phone shows the same "You've used today's searches" message for both
    if (over) return reply({ error: over }, 429);
    const str = (v: unknown, n: number) => typeof v === "string" ? v.slice(0, n) : null;
    const { data: row, error } = await db.from("searches").insert({
      prompt, city: str(body.city, 120), country: str(body.country, 120), want: str(body.want, 300), web: body.web !== false, place: typeof body.place === "string" ? placeOf(body) : null,  // older apps: matched on city and country later
      effort: ["low", "medium", "high"].includes(body.effort) ? body.effort : "medium",
      pv: Number(body.pv) || 1, device,
    }).select("id").single();
    if (error || !row) { console.error("insert failed", error); return reply({ error: "server_error", detail: String(error?.message || "").slice(0, 200) }, 500); }
    // A new city (not "Suggest more"): quick first spots, then the deep search
    later(runStep(row.id));
    if (!more && body.web !== false) later(quickSpots(row.id, prompt, "low"));
    return reply({ id: row.id });
  }

  // v178 (Jamie, 5 Dec): Stop on the phone once you've found the spots you like. Only a running search can be stopped;
  // a stopped search is never "done", so it's never shared with others as a city's list, and its running step ends at its next heartbeat.
  if (body.action === "stop" && typeof body.id === "string") {
    const { data } = await db.from("searches").update({ status: "stopped", error: "stopped", updated_at: new Date().toISOString() }).eq("id", body.id).eq("status", "running").select("id");
    return reply({ ok: true, stopped: !!(data && data.length) });
  }

  if (body.action === "step" && typeof body.id === "string") { later(runStep(body.id)); return reply({ ok: true }); }

  if (body.action === "status" && typeof body.id === "string") {
    const { data: row } = await db.from("searches").select("status, result, error, searches, cost, web, steps, updated_at, created_at, partial").eq("id", body.id).single();
    if (!row) return reply({ error: "not_found" }, 404);
    // A step that died without handing over (rare): start the next one now.
    if (row.status === "running" && Date.now() - Date.parse(row.updated_at) > STALE_MS) later(runStep(body.id));
    return reply({ status: row.status, result: row.result, error: row.error, searches: row.searches, cost: Number(row.cost), web: row.web, steps: row.steps, started: row.created_at, ...(row.status === "running" && row.partial ? { partial: row.partial } : {}) });
  }

  return reply({ error: "bad_request" }, 400);
});
