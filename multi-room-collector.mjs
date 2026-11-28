#!/usr/bin/env node
/**
 * Multi-room 1xBet Crash collector → CSV
 *
 * Opens N parallel SignalR WebSocket connections. Each connection is
 * assigned to a different room/stream by the server. All stageIds from
 * all rooms are merged into one CSV.
 *
 * Usage:
 *   node multi-room-collector.mjs                     # 50 conns, 10 min, crash_all.csv
 *   node multi-room-collector.mjs --conns 40 --minutes 5 --out data.csv
 *   node multi-room-collector.mjs --conns 60 --minutes 30 --out D:/data/crash.csv
 *
 * CSV columns: stageId, bets_amount, players_count, total_gain, crash_coef
 * - Only completed rounds (crash_coef known) are written
 * - File is rewritten after every completed round
 * - New timestamped file each run (if --stamp)
 */
import { writeFile, mkdir } from "node:fs/promises";
import { dirname, resolve } from "node:path";

const SEP = "\x1e";
const QUERY =
  "ref=36&gr=666&whence=55&fcountry=85&appGuid=games-web-host-b2c-web-v3&lng=fa&v=1.5";
const HUB = `wss://ir.1xbet.com/games-frame/sockets/crash?${QUERY}`;

const COLUMNS = ["stageId", "bets_amount", "players_count", "total_gain", "crash_coef"];

// ---------- args ----------
function parseArgs(argv) {
  const out = { conns: 50, minutes: 10, out: "crash_all.csv", stamp: false, verbose: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--conns") out.conns = Number(argv[++i]) || out.conns;
    else if (a === "--minutes") out.minutes = Number(argv[++i]) || out.minutes;
    else if (a === "--out") out.out = argv[++i];
    else if (a === "--stamp") out.stamp = true;
    else if (a === "--verbose" || a === "-v") out.verbose = true;
    else if (a === "--help" || a === "-h") {
      console.log("Usage: node multi-room-collector.mjs [--conns N] [--minutes M] [--out file.csv] [--stamp] [--verbose]");
      process.exit(0);
    }
  }
  return out;
}
const args = parseArgs(process.argv.slice(2));

let outPath = resolve(args.out);
if (args.stamp) {
  const d = new Date();
  const p = (n) => String(n).padStart(2, "0");
  const stamp = `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}_${p(d.getHours())}-${p(d.getMinutes())}-${p(d.getSeconds())}`;
  const ext = outPath.endsWith(".csv") ? ".csv" : "";
  const base = ext ? outPath.slice(0, -4) : outPath;
  outPath = `${base}_${stamp}${ext || ".csv"}`;
}

// ---------- round store ----------
const rounds = new Map(); // stageId -> row
const order = [];
const streamIds = new Map(); // connIndex -> stream signature (first stage seen)

function ensure(id) {
  id = Number(id);
  if (Number.isNaN(id)) return null;
  if (!rounds.has(id)) {
    rounds.set(id, {
      stageId: id,
      bets_amount: null,
      players_count: null,
      total_gain: null,
      crash_coef: null,
      _events: 0,
      _seen: new Set(), // which conns saw it
    });
    order.push(id);
  }
  return rounds.get(id);
}

function handleEvent(connIdx, target, args) {
  const a = Array.isArray(args) ? args[0] : args;
  if (!a || typeof a !== "object") return;
  const id = a.l != null ? a.l : a.stageId;
  const row = ensure(id);
  if (!row) return;
  row._events++;
  row._seen.add(connIdx);

  // track stream identity
  if (!streamIds.has(connIdx)) streamIds.set(connIdx, id);

  switch (target) {
    case "OnRegistration":
      if (a.bid != null) row.bets_amount = a.bid;
      if (a.n != null) row.players_count = a.n;
      if (a.won != null) row.total_gain = a.won;
      if (a.p != null) row.crash_coef = a.p; // ended round on connect
      break;
    case "OnBetting":
      if (a.bid != null) row.bets_amount = a.bid;
      if (a.n != null) row.players_count = a.n;
      if (a.won != null) row.total_gain = a.won;
      break;
    case "OnBets":
      if (a.bid != null) row.bets_amount = a.bid;
      if (a.n != null) row.players_count = a.n;
      break;
    case "OnCashouts":
      if (a.won != null) row.total_gain = a.won;
      if (a.n != null) row.players_count = a.n;
      break;
    case "OnCrash":
      if (a.f != null) row.crash_coef = a.f;
      break;
    case "OnResult":
      if (a.f != null) row.crash_coef = a.f;
      break;
  }
}

function completedRows() {
  return order
    .map((id) => rounds.get(id))
    .filter((r) => r && r.crash_coef != null)
    .map((r) => ({
      stageId: r.stageId,
      bets_amount: r.bets_amount,
      players_count: r.players_count,
      total_gain: r.total_gain != null ? r.total_gain : 0,
      crash_coef: r.crash_coef,
    }))
    .sort((a, b) => a.stageId - b.stageId); // ascending by stageId
}

function toCSV() {
  const lines = [COLUMNS.join(",")];
  for (const r of completedRows()) {
    lines.push(COLUMNS.map((c) => (r[c] == null ? "" : String(r[c]))).join(","));
  }
  return lines.join("\n") + "\n";
}

// ---------- file writer (debounced) ----------
let writeTimer = null;
let writes = 0;
async function writeNow() {
  try {
    await mkdir(dirname(outPath), { recursive: true });
    await writeFile(outPath, toCSV(), "utf8");
    writes++;
  } catch (e) {
    console.error("write error:", e.message);
  }
}
function scheduleWrite(delay = 500) {
  if (writeTimer) clearTimeout(writeTimer);
  writeTimer = setTimeout(() => {
    writeTimer = null;
    writeNow();
  }, delay);
}

// ---------- one connection ----------
function connect(idx) {
  return new Promise((resolveConn) => {
    let ws;
    try {
      ws = new WebSocket(HUB);
    } catch (e) {
      console.error(`conn-${idx} create error:`, e.message);
      resolveConn({ idx, ok: false, error: e.message });
      return;
    }
    let buf = "";
    let handshakeDone = false;
    let closed = false;
    let events = 0;

    const finish = (why) => {
      if (closed) return;
      closed = true;
      try { ws.close(); } catch {}
      resolveConn({ idx, ok: handshakeDone, why, events });
    };

    const timer = setTimeout(() => finish("timeout"), args.minutes * 60_000 + 5000);

    ws.addEventListener("open", () => {
      ws.send(JSON.stringify({ protocol: "json", version: 1 }) + SEP);
    });

    ws.addEventListener("message", (ev) => {
      buf += ev.data;
      let idx2;
      while ((idx2 = buf.indexOf(SEP)) !== -1) {
        const raw = buf.slice(0, idx2);
        buf = buf.slice(idx2 + 1);
        if (!raw.trim()) continue;
        let msg = null;
        try { msg = JSON.parse(raw); } catch { continue; }

        // handshake ack
        if (msg && typeof msg === "object" && Object.keys(msg).length === 0 && !handshakeDone) {
          handshakeDone = true;
          ws.send(JSON.stringify({ type: 1, target: "Guest", arguments: [{ activity: 30, currency: 31 }] }) + SEP);
          continue;
        }
        if (msg.type === 7) { clearTimeout(timer); finish("server-close"); return; }
        if (msg.type === 1 && msg.target) {
          events++;
          handleEvent(idx, msg.target, msg.arguments);
          if (args.verbose && msg.target === "OnCrash") {
            const a0 = Array.isArray(msg.arguments) ? msg.arguments[0] : {};
            console.log(`  [conn-${idx}] crash l=${a0.l} f=${a0.f}`);
          }
        }
      }
    });

    ws.addEventListener("close", () => { clearTimeout(timer); finish("close"); });
    ws.addEventListener("error", () => { clearTimeout(timer); finish("error"); });
  });
}

// ---------- main ----------
console.log("Multi-room Crash collector");
console.log(`  connections: ${args.conns}`);
console.log(`  duration:    ${args.minutes} min`);
console.log(`  output:      ${outPath}`);
console.log(`  hub:         ${HUB.slice(0, 100)}…`);
console.log("");

const deadline = Date.now() + args.minutes * 60_000;
const statTimer = setInterval(() => {
  const done = completedRows().length;
  const left = Math.max(0, Math.ceil((deadline - Date.now()) / 1000));
  const uniqueStreams = new Set(streamIds.values()).size;
  console.log(
    `[${new Date().toISOString().slice(11, 19)}] rounds=${rounds.size} completed=${done} ` +
    `streams=${uniqueStreams}/${streamIds.size} writes=${writes} t-${left}s`,
  );
  scheduleWrite(0);
}, 5000);

console.log(`opening ${args.conns} connections…`);
const results = await Promise.all(
  Array.from({ length: args.conns }, (_, i) => connect(i)),
);

clearInterval(statTimer);
if (writeTimer) clearTimeout(writeTimer);
await writeNow();

const ok = results.filter((r) => r.ok).length;
const uniqueStreams = new Set(streamIds.values()).size;
const done = completedRows();

console.log("\n===== DONE =====");
console.log(`connections ok: ${ok}/${args.conns}`);
console.log(`unique streams: ${uniqueStreams}`);
console.log(`rounds seen:    ${rounds.size}`);
console.log(`completed:      ${done.length}`);
console.log(`file writes:    ${writes}`);
console.log(`output:         ${outPath}`);

if (done.length) {
  const sorted = done.map((r) => r.stageId).sort((a, b) => a - b);
  const gaps = [];
  for (let i = 1; i < sorted.length; i++) gaps.push(sorted[i] - sorted[i - 1]);
  if (gaps.length) {
    gaps.sort((a, b) => a - b);
    console.log(`stageId gaps:   min=${gaps[0]} median=${gaps[Math.floor(gaps.length / 2)]} max=${gaps[gaps.length - 1]}`);
    const ones = gaps.filter((g) => g === 1).length;
    console.log(`consecutive (gap=1): ${ones}/${gaps.length}`);
  }
}

process.exit(0);
