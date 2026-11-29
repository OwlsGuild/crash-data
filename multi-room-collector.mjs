#!/usr/bin/env node
/**
 * Multi-room 1xBet Crash collector → CSV (room rotation + room_id attribution)
 *
 * Strategy (coupon-collector with duplicate recycling):
 *  1. Open N parallel SignalR connections (server assigns random rooms)
 *  2. Detect duplicates: two connections on the SAME room see overlapping
 *     stageIds; connections on different rooms see disjoint stageIds
 *     (stageId is a platform-wide unique counter)
 *  3. Close one connection from each duplicate group → it reconnects
 *     → lands on a (probably new) room
 *  4. Repeat until no duplicates remain → we hold max unique rooms
 *
 * room_id attribution (guaranteed correct because a stageId identifies
 * exactly one round globally, and only connections on that round's room
 * ever receive its events):
 *  - first connection to observe a stageId claims it for its room
 *  - if a stage later shows up on a connection attributed to a different
 *    room → the two room ids are the same physical room → union-find merge
 *
 * Usage:
 *   node multi-room-collector.mjs --conns 140 --minutes 300 \
 *     --out data/crash_2026-11-29_00-00.csv \
 *     --merge-from data/crash_all.csv --also data/crash_all.csv
 *   node multi-room-collector.mjs --conns 140 --minutes 10 --out crash_all.csv --merge
 *
 * Outputs:
 *   --out   file written with THIS run's live rows only (when --also given,
 *           otherwise full in-memory set — old behaviour)
 *   --also  second file written with seeded + live rows (cumulative)
 *   --merge-from <path>  seed memory from an existing CSV
 *   --merge  shorthand: seed from --out (old behaviour)
 */
import { writeFile, mkdir, readFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";

const SEP = "\x1e";
const QUERY =
  "ref=36&gr=666&whence=55&fcountry=85&appGuid=games-web-host-b2c-web-v3&lng=fa&v=1.5";
const HUB = `wss://ir.1xbet.com/games-frame/sockets/crash?${QUERY}`;

const COLUMNS = [
  "stageId",
  "bets_amount",
  "players_count",
  "total_gain",
  "crash_coef",
  "room_id",
  "start_ts",      // epoch ms — OnStart.ts (flight start); fallback registration t
  "crash_ts",      // epoch ms — OnCrash.ts
  "duration_ms",   // crash_ts - start_ts (flight duration; 0..1h guard)
  "kx",            // raw registration speed parameter (formula gainCoef = kx*1000)
  "bet_open_ts",   // epoch ms — OnBetting.ts = betting-window open (n_samples rel anchor)
  "bet_close_ts",  // epoch ms — OnStart.ts = betting close / flight start
  "run_id",        // run stamp (UTC YYYY-MM-DD_HH-MM) — disambiguates room_id across runs
  "n_samples",     // JSON (always last): up to 6 receipt-timestamped live samples/round
                   //   (uncapped for the first --rich-rounds rounds)
];

// ---------- args ----------
function parseArgs(argv) {
  const out = {
    conns: 140,
    minutes: 10,
    out: "crash_all.csv",
    stamp: false,
    verbose: false,
    merge: false,
    mergeFrom: null,
    also: null,
    rawLog: null,
    runId: null,
    richRound: 0,
    rotateEvery: 25, // seconds between duplicate-recycling passes
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--conns") out.conns = Number(argv[++i]) || out.conns;
    else if (a === "--minutes") out.minutes = Number(argv[++i]) || out.minutes;
    else if (a === "--out") out.out = argv[++i];
    else if (a === "--stamp") out.stamp = true;
    else if (a === "--merge") out.merge = true;
    else if (a === "--merge-from") out.mergeFrom = argv[++i];
    else if (a === "--also") out.also = argv[++i];
    else if (a === "--raw-log") out.rawLog = argv[++i];
    else if (a === "--run-id") out.runId = argv[++i];
    else if (a === "--rich-rounds") out.richRound = Number(argv[++i]) || 0;
    else if (a === "--rotate-every") out.rotateEvery = Number(argv[++i]) || out.rotateEvery;
    else if (a === "--verbose" || a === "-v") out.verbose = true;
    else if (a === "--help" || a === "-h") {
      console.log(
        "Usage: node multi-room-collector.mjs [--conns N] [--minutes M] [--out file.csv]\n" +
        "       [--stamp] [--merge] [--merge-from path] [--also path]\n" +
        "       [--raw-log events.jsonl] [--run-id ID] [--rich-rounds N]\n" +
        "       [--rotate-every SEC] [--verbose]",
      );
      process.exit(0);
    }
  }
  return out;
}
const args = parseArgs(process.argv.slice(2));

// run identity: UTC stamp (matches workflow filename stamp so rows join to files)
const RUN_ID =
  args.runId ||
  (() => {
    const d = new Date();
    const p = (n) => String(n).padStart(2, "0");
    return `${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())}_${p(d.getUTCHours())}-${p(d.getUTCMinutes())}`;
  })();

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
const connStages = new Map(); // connIdx -> Set(stageId)  — for duplicate detection
const connCtl = new Map(); // connIdx -> { close(why) }

// room attribution: stable room ids via union-find
const stageRoom = new Map(); // stageId -> room root
const connRoom = new Map(); // connIdx -> room root
const roomParent = new Map(); // roomId -> parent (merges)
let nextRoomId = 1;
let roomMerges = 0;

function findR(x) {
  if (!roomParent.has(x)) roomParent.set(x, x);
  let r = x;
  while (roomParent.get(r) !== r) r = roomParent.get(r);
  let c = x;
  while (roomParent.get(c) !== c) {
    const n = roomParent.get(c);
    roomParent.set(c, r);
    c = n;
  }
  return r;
}

function unionR(a, b) {
  const ra = findR(a);
  const rb = findR(b);
  if (ra === rb) return ra;
  roomParent.set(ra, rb);
  roomMerges++;
  return rb;
}

/**
 * Attribute a stageId to a room.
 * Invariant: one global stageId = one round = one room. If a stage shows up
 * on two different attributed rooms, those rooms are the same physical room
 * → union them. First attribution never guesses: it only claims (conn, stage)
 * pairs actually observed on the wire.
 */
function attribute(connIdx, stageId) {
  const cR = connRoom.has(connIdx) ? findR(connRoom.get(connIdx)) : null;
  const sR = stageRoom.has(stageId) ? findR(stageRoom.get(stageId)) : null;
  if (cR != null && sR != null) {
    if (cR !== sR) {
      const root = unionR(cR, sR);
      connRoom.set(connIdx, root);
      // stageRoom entries pointing at old roots resolve via findR at read time
    }
  } else if (cR != null) {
    stageRoom.set(stageId, cR);
  } else if (sR != null) {
    connRoom.set(connIdx, sR);
  } else {
    const nr = nextRoomId++;
    roomParent.set(nr, nr);
    connRoom.set(connIdx, nr);
    stageRoom.set(stageId, nr);
  }
}

function roomOf(stageId) {
  const r = stageRoom.get(stageId);
  return r == null ? "" : findR(r);
}

function attributedRoomCount() {
  const roots = new Set();
  for (const r of stageRoom.values()) roots.add(findR(r));
  return roots.size;
}

// first --rich-rounds rounds keep their FULL sample sequence (uncapped export)
let richBudget = args.richRound > 0 ? args.richRound : 0;
// last registration kx seen this run (payload speed param; assumed run-constant)
let runKx = null;

function ensure(id) {
  id = Number(id);
  if (Number.isNaN(id)) return null;
  if (!rounds.has(id)) {
    const row = {
      stageId: id,
      bets_amount: null,
      players_count: null,
      total_gain: null,
      crash_coef: null,
      _events: 0,
      _startTs: null,    // epoch ms — flight start (OnStart.ts, fallback reg.t)
      _betOpenTs: null,  // epoch ms — betting window open (OnBetting.ts)
      _betCloseTs: null, // epoch ms — betting close / flight start (OnStart.ts)
      _crashTs: null,    // epoch ms — crash moment (OnCrash.ts)
      _kx: null,         // raw registration kx for this round
      _samples: [],      // live [{t, ph, n, bid, won, f?, ts?}] receipt-time ms
      _nsRaw: null,      // seeded n_samples JSON string (from --merge-from)
      _runId: null,      // seeded run_id (from --merge-from)
      _rich: false,      // full uncapped samples for first N rounds
    };
    rounds.set(id, row);
    order.push(id);
  }
  return rounds.get(id);
}

function pushSample(row, s) {
  if (!row._samples) row._samples = [];
  if (!row._rich && richBudget > 0) {
    row._rich = true;
    richBudget--;
  }
  // 40 (not 20): busy rounds emit 20+ OnBets pushes — a low cap truncates
  // during betting and silently drops the later fly/crash samples
  const cap = row._rich ? 60 : 40;
  if (row._samples.length < cap) row._samples.push(s);
}

/**
 * Export up to 6 timestamped live samples per round:
 * first+last betting sample, join snapshot, first+last flight sample.
 * t = client receipt time (epoch ms); rel = ms after start_ts.
 * This answers "was the bettor count already visible mid-round":
 * ph "bet" samples carry live n/bid during the betting window,
 * ph "fly" samples carry live n/won while the multiplier climbs.
 */
function exportSamples(row) {
  if (row._nsRaw) return row._nsRaw; // seeded row — pass through
  const ss = row._samples || [];
  if (!ss.length) return "";
  let pick = ss;
  if (ss.length > 7 && !row._rich) {
    const bet = ss.filter((s) => s.ph === "bet");
    const fly = ss.filter((s) => s.ph === "fly" || s.ph === "crash");
    const snap = ss.filter((s) => s.ph === "snap");
    const crashes = ss.filter((s) => s.ph === "crash");
    const chosen = [];
    if (bet.length) {
      chosen.push(bet[0]); // window open
      if (bet.length >= 3) chosen.push(bet[Math.floor(bet.length / 2)]); // mid-window
      chosen.push(bet[bet.length - 1]); // close (≈ final n) — always kept
    }
    if (snap.length) chosen.push(snap[0]); // join snapshot
    if (fly.length) chosen.push(fly[0]); // climb start (carries first won)
    if (crashes.length) chosen.push(crashes[crashes.length - 1]); // crash receipt
    pick = [...new Set(chosen)].sort((a, b) => a.t - b.t);
  }
  // rel anchor: betting-window open (bet_open_ts), else flight start, else first sample
  const t0 =
    row._betOpenTs != null ? row._betOpenTs
    : row._startTs != null ? row._startTs
    : pick[0].t;
  const slim = pick.map((s) => ({
    rel: s.t - t0,
    t: s.t, // client receipt time (epoch ms) — NOT server time
    ph: s.ph,
    ...(s.n != null ? { n: s.n } : {}),
    ...(s.bid != null ? { bid: s.bid } : {}),
    ...(s.won != null ? { won: s.won } : {}),
    ...(s.f != null ? { f: s.f } : {}),
    ...(s.ts != null ? { ts: s.ts } : {}), // server ts when the event carried one
  }));
  return JSON.stringify(slim);
}

// ---------- raw event log (--raw-log): full payloads for crypto audit ----------
const rawBuf = [];
const rawSeen = new Map();
function pushRaw(target, payload) {
  const c = rawSeen.get(target) || 0;
  if (c >= 5) return; // first 5 full payloads per target
  rawSeen.set(target, c + 1);
  rawBuf.push({ wall_ms: Date.now(), target, payload });
}
async function flushRaw() {
  if (!args.rawLog || !rawBuf.length) return;
  try {
    const p = resolve(args.rawLog);
    await mkdir(dirname(p), { recursive: true });
    await writeFile(p, rawBuf.map((x) => JSON.stringify(x)).join("\n") + "\n", "utf8");
  } catch (e) {
    console.error("raw-log write:", e.message);
  }
}

function handleEvent(connIdx, target, args) {
  const a = Array.isArray(args) ? args[0] : args;
  if (!a || typeof a !== "object") return;
  const id = a.l != null ? a.l : a.stageId;
  const row = ensure(id);
  if (!row) return;
  row._events++;

  // per-conn stage set (for duplicate/room detection)
  if (!connStages.has(connIdx)) connStages.set(connIdx, new Set());
  connStages.get(connIdx).add(id);

  // room attribution: this connection observed this round → same room
  attribute(connIdx, id);

  switch (target) {
    case "OnRegistration":
      if (a.bid != null) row.bets_amount = a.bid;
      if (a.n != null) row.players_count = a.n;
      if (a.won != null) row.total_gain = a.won;
      if (a.p != null) row.crash_coef = a.p;
      // a.t = ms ELAPSED since flight start (client computes Date.now() - e.t);
      // convert to epoch. Guard: sane elapsed 0 < t < 1h. OnStart.ts overrides.
      if (a.t != null && a.t > 0 && a.t < 3600000 && row._startTs == null) {
        row._startTs = Date.now() - a.t;
      }
      // speed parameter for the growth formula (gainCoef = kx * 1000)
      if (a.kx != null) {
        row._kx = a.kx;
        runKx = a.kx;
        kxSeen.add(a.kx);
      }
      // fs[] = last 10 finished rounds of THIS room [{l, f}] — harvest as
      // history rows (same connection → same room attribution)
      if (Array.isArray(a.fs)) {
        for (const h of a.fs) {
          if (!h || h.l == null || h.f == null) continue;
          const hr = ensure(h.l);
          if (!hr) continue;
          if (hr.crash_coef == null) hr.crash_coef = h.f;
          attribute(connIdx, h.l);
        }
      }
      pushSample(row, {
        t: Date.now(), ph: "snap",
        n: a.n ?? null, bid: a.bid ?? null, won: a.won ?? null,
      });
      break;
    case "OnStage":
      break;
    case "OnBetting":
      if (a.bid != null) row.bets_amount = a.bid;
      if (a.n != null) row.players_count = a.n;
      if (a.won != null) row.total_gain = a.won;
      if (a.ts != null && row._betOpenTs == null) row._betOpenTs = a.ts;
      pushSample(row, {
        t: Date.now(), ph: "bet",
        n: a.n ?? null, bid: a.bid ?? null, won: a.won ?? null,
        ts: a.ts ?? null,
      });
      break;
    case "OnStart":
      if (a.ts != null) {
        row._startTs = a.ts;
        row._betCloseTs = a.ts; // betting closes exactly when flight starts
      }
      pushSample(row, {
        t: Date.now(), ph: "open",
        f: a.f ?? null, ts: a.ts ?? null,
      });
      break;
    case "OnBets":
      if (a.bid != null) row.bets_amount = a.bid;
      if (a.n != null) row.players_count = a.n;
      pushSample(row, {
        t: Date.now(), ph: "bet",
        n: a.n ?? null, bid: a.bid ?? null,
      });
      break;
    case "OnCashouts":
      if (a.won != null) row.total_gain = a.won;
      if (a.n != null) row.players_count = a.n;
      // live while the multiplier climbs: n (bettors), won (gross paid so far)
      pushSample(row, {
        t: Date.now(), ph: "fly",
        n: a.n ?? null, won: a.won ?? null,
      });
      break;
    case "OnCrash":
      if (a.f != null) row.crash_coef = a.f;
      if (a.ts != null) row._crashTs = a.ts;
      pushSample(row, {
        t: Date.now(), ph: "crash",
        f: a.f ?? null, ts: a.ts ?? null,
      });
      break;
    case "OnResult":
      if (a.f != null) row.crash_coef = a.f;
      break;
  }
}

function completedRows({ liveOnly = false } = {}) {
  return order
    .map((id) => rounds.get(id))
    .filter((r) => r && r.crash_coef != null)
    .filter((r) => !liveOnly || !r._merged)
    .map((r) => ({
      stageId: r.stageId,
      bets_amount: r.bets_amount,
      players_count: r.players_count,
      // null stays null → "" in CSV: EMPTY = never observed, 0 = literal zero payout
      total_gain: r.total_gain,
      crash_coef: r.crash_coef,
      room_id: r._merged ? (r._room ?? "") : roomOf(r.stageId),
      start_ts: r._startTs != null ? r._startTs : "",
      crash_ts: r._crashTs != null ? r._crashTs : "",
      duration_ms:
        r._startTs != null && r._crashTs != null &&
        r._crashTs > r._startTs && r._crashTs - r._startTs <= 3600000
          ? r._crashTs - r._startTs
          : "", // guard: rounds last minutes; rejects unit mismatches/garbage
      kx: r._kx ?? runKx ?? "",
      bet_open_ts: r._betOpenTs != null ? r._betOpenTs : "",
      bet_close_ts: r._betCloseTs != null ? r._betCloseTs : "",
      run_id: r._runId ?? (r._merged ? "" : RUN_ID),
      n_samples: exportSamples(r),
    }))
    .sort((a, b) => a.stageId - b.stageId);
}

// ---------- merge existing CSV (--merge / --merge-from) ----------
function splitCsvLine(line) {
  const out = [];
  let cur = "";
  let q = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (q) {
      if (ch === '"') {
        if (line[i + 1] === '"') { cur += '"'; i++; } else q = false;
      } else cur += ch;
    } else if (ch === '"') {
      q = true;
    } else if (ch === ",") {
      out.push(cur);
      cur = "";
    } else cur += ch;
  }
  out.push(cur);
  return out;
}

async function loadExistingCsv(path) {
  let loaded = 0;
  try {
    const text = await readFile(path, "utf8");
    const lines = text.split(/\r?\n/).filter((l) => l.trim());
    if (lines.length < 2) return 0;
    // header-name mapping → tolerates every historical layout
    // (6-col room-only, 10-col with n_samples mid-row, current 14-col)
    const cols = splitCsvLine(lines[0]);
    const ix = (name) => cols.indexOf(name);
    const iStage = ix("stageId");
    const iBet = ix("bets_amount");
    const iN = ix("players_count");
    const iWon = ix("total_gain");
    const iCoef = ix("crash_coef");
    const iRoom = ix("room_id");
    const iStart = ix("start_ts");
    const iCrash = ix("crash_ts");
    const iKx = ix("kx");
    const iBOpen = ix("bet_open_ts");
    const iBClose = ix("bet_close_ts");
    const iRun = ix("run_id");
    const iSamp = ix("n_samples");
    if (iStage < 0 || iCoef < 0) return 0;
    const num = (p, i) => (i < 0 || p[i] === "" || p[i] == null ? null : Number(p[i]));
    for (const line of lines.slice(1)) {
      const p = splitCsvLine(line);
      if (p.length <= iStage) continue;
      const id = Number(p[iStage]);
      if (!Number.isFinite(id)) continue;
      const row = ensure(id);
      if (!row) continue;
      if (row.crash_coef != null) continue;
      row.bets_amount = num(p, iBet);
      row.players_count = num(p, iN);
      row.total_gain = num(p, iWon);
      row.crash_coef = num(p, iCoef);
      row._merged = true; // seeded from a previous run, not observed live
      const rm = num(p, iRoom);
      if (rm != null) row._room = rm;
      const st = num(p, iStart);
      if (st != null) row._startTs = st;
      const ct = num(p, iCrash);
      if (ct != null) row._crashTs = ct;
      const kx = num(p, iKx);
      if (kx != null) row._kx = kx;
      const bo = num(p, iBOpen);
      if (bo != null) row._betOpenTs = bo;
      const bc = num(p, iBClose);
      if (bc != null) row._betCloseTs = bc;
      if (iRun >= 0 && p[iRun]) row._runId = p[iRun];
      if (iSamp >= 0 && p[iSamp]) row._nsRaw = p[iSamp];
      loaded++;
    }
  } catch (e) {
    if (e.code !== "ENOENT") console.error("merge read error:", e.message);
  }
  return loaded;
}

// ---------- file writer (debounced, dual output) ----------
let writeTimer = null;
let writes = 0;
const alsoPath = args.also ? resolve(args.also) : null;
const seedPath = args.mergeFrom
  ? resolve(args.mergeFrom)
  : args.merge
    ? (alsoPath ?? outPath)
    : null;

async function writeOne(path, liveOnly) {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, toCSV({ liveOnly }), "utf8");
}

async function writeNow() {
  try {
    // primary --out: live rows only when a cumulative --also file exists
    await writeOne(outPath, alsoPath != null);
    writes++;
    if (alsoPath && alsoPath !== outPath) {
      await writeOne(alsoPath, false);
      writes++;
    }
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

function toCSV({ liveOnly = false } = {}) {
  const esc = (v) => {
    const s = v == null ? "" : String(v);
    return /[",\n\r]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
  };
  const lines = [COLUMNS.join(",")];
  for (const r of completedRows({ liveOnly })) {
    lines.push(COLUMNS.map((c) => esc(r[c])).join(","));
  }
  return lines.join("\n") + "\n";
}

// ---------- one connection (with close control) ----------
// Guest invoke round-trip samples (client-receipt clock, one per connection)
const rttSamples = [];
const kxSeen = new Set();

function connect(connIdx, deadline) {
  return new Promise((resolveConn) => {
    let ws;
    try {
      ws = new WebSocket(HUB);
    } catch (e) {
      resolveConn({ connIdx, ok: false, error: e.message });
      return;
    }
    let buf = "";
    let handshakeDone = false;
    let closed = false;
    let events = 0;
    let guestSentAt = null;
    let rttDone = false;
    const startedAt = Date.now();

    const finish = (why) => {
      if (closed) return;
      closed = true;
      connCtl.delete(connIdx);
      try { ws.close(); } catch {}
      resolveConn({ connIdx, ok: handshakeDone, why, events, lived: Date.now() - startedAt });
    };

    connCtl.set(connIdx, { close: (why = "rotate") => finish(why) });

    // hard stop at deadline + grace
    const timer = setTimeout(() => finish("timeout"), deadline - Date.now() + 5000);

    ws.addEventListener("open", () => {
      ws.send(JSON.stringify({ protocol: "json", version: 1 }) + SEP);
    });

    ws.addEventListener("message", (ev) => {
      buf += ev.data;
      let i;
      while ((i = buf.indexOf(SEP)) !== -1) {
        const raw = buf.slice(0, i);
        buf = buf.slice(i + 1);
        if (!raw.trim()) continue;
        let msg = null;
        try { msg = JSON.parse(raw); } catch { continue; }

        if (msg && typeof msg === "object" && Object.keys(msg).length === 0 && !handshakeDone) {
          handshakeDone = true;
          guestSentAt = Date.now();
          ws.send(JSON.stringify({ type: 1, target: "Guest", arguments: [{ activity: 30, currency: 31 }] }) + SEP);
          continue;
        }
        if (msg.type === 7) { clearTimeout(timer); finish("server-close"); return; }
        // RTT: Guest send → first hub response of any kind (type1 event or type3 completion)
        if (!rttDone && guestSentAt != null && ((msg.type === 1 && msg.target) || msg.type === 3)) {
          rttDone = true;
          rttSamples.push(Date.now() - guestSentAt);
        }
        if (msg.type === 1 && msg.target) {
          if (args.rawLog) pushRaw(msg.target, msg.arguments);
          events++;
          handleEvent(connIdx, msg.target, msg.arguments);
          if (args.verbose && msg.target === "OnCrash") {
            const a0 = Array.isArray(msg.arguments) ? msg.arguments[0] : {};
            console.log(`  [conn-${connIdx}] crash l=${a0.l} f=${a0.f}`);
          }
        } else if (msg.type === 3 && args.rawLog) {
          // invoke completions (Guest ack etc.) — may carry extra fields
          pushRaw(`completion:${msg.target ?? "?"}`, {
            error: msg.error ?? null,
            result: msg.result ?? null,
          });
        }
      }
    });

    ws.addEventListener("close", () => { clearTimeout(timer); finish("close"); });
    ws.addEventListener("error", () => { clearTimeout(timer); finish("error"); });
  });
}

// ---------- duplicate detection & rotation ----------
// Two connections are on the SAME room iff their stageId sets overlap.
// (stageIds are globally unique — different rooms never share one.)
function findDuplicates() {
  // union-find over connIdx using set overlap
  const ids = [...connStages.keys()].filter((k) => (connStages.get(k)?.size || 0) > 0);
  const parent = new Map(ids.map((id) => [id, id]));
  const find = (x) => {
    while (parent.get(x) !== x) {
      parent.set(x, parent.get(parent.get(x)));
      x = parent.get(x);
    }
    return x;
  };
  const union = (a, b) => {
    const ra = find(a), rb = find(b);
    if (ra !== rb) parent.set(ra, rb);
  };
  // index stageId → conn list for fast overlap check
  const stageToConns = new Map();
  for (const cid of ids) {
    for (const s of connStages.get(cid)) {
      if (!stageToConns.has(s)) stageToConns.set(s, []);
      stageToConns.get(s).push(cid);
    }
  }
  for (const conns of stageToConns.values()) {
    for (let i = 1; i < conns.length; i++) union(conns[0], conns[i]);
  }
  // group
  const groups = new Map();
  for (const cid of ids) {
    const root = find(cid);
    if (!groups.has(root)) groups.set(root, []);
    groups.get(root).push(cid);
  }
  return [...groups.values()];
}

// ---------- main ----------
console.log("Multi-room Crash collector (rotation mode)");
console.log(`  connections:  ${args.conns}`);
console.log(`  duration:     ${args.minutes} min`);
console.log(`  rotate every: ${args.rotateEvery}s`);
console.log(`  output:       ${outPath}${alsoPath && alsoPath !== outPath ? `\n  cumulative:   ${alsoPath}` : ""}`);
console.log(`  seed from:    ${seedPath || "(none)"}`);
console.log(`  raw log:      ${args.rawLog || "(off)"}`);
console.log(`  run id:       ${RUN_ID}`);
console.log(`  rich rounds:  ${args.richRound || 0} (full uncapped samples)`);
console.log("");

if (seedPath) {
  const loaded = await loadExistingCsv(seedPath);
  console.log(`  merged existing rows: ${loaded}`);
}

const deadline = Date.now() + args.minutes * 60_000;

const closeReasons = new Map();
let totalAttempts = 0;
let rotations = 0;
function bumpReason(why) {
  closeReasons.set(why, (closeReasons.get(why) || 0) + 1);
}

async function runSlot(slot) {
  let attempt = 0;
  let failStreak = 0;
  while (Date.now() < deadline) {
    attempt++;
    totalAttempts++;
    const connIdx = slot * 10000 + attempt;
    const r = await connect(connIdx, deadline);
    bumpReason(r.why || r.error || "unknown");
    // clear stage set of closed conn so groups don't grow stale
    connStages.delete(connIdx);
    if (Date.now() >= deadline) break;

    // success = handshake completed AND lived > 5s (not an instant error)
    const success = r.ok && r.lived > 5000;
    if (success) {
      failStreak = 0;
      await new Promise((res) => setTimeout(res, 300 + Math.random() * 900));
    } else {
      // exponential backoff on failures — don't hammer a rate-limited server
      failStreak++;
      const delay = Math.min(30000, 1000 * Math.pow(2, Math.min(failStreak, 5)));
      const jitter = delay * (0.5 + Math.random() * 0.5);
      if (failStreak <= 6 || failStreak % 10 === 0) {
        console.log(`  [slot ${slot}] fail#${failStreak}, backoff ${Math.round(jitter / 1000)}s`);
      }
      await new Promise((res) => setTimeout(res, jitter));
    }
  }
}

// staggered starts
const STAGGER_MS = Math.min(1500, Math.max(40, Math.floor(35000 / args.conns)));
console.log(`opening ${args.conns} connections (stagger ${STAGGER_MS}ms)...`);

const statTimer = setInterval(() => {
  const done = completedRows({ liveOnly: true }).length;
  const left = Math.max(0, Math.ceil((deadline - Date.now()) / 1000));
  const liveConns = connCtl.size;
  console.log(
    `[${new Date().toISOString().slice(11, 19)}] rounds=${rounds.size} completed=${done} ` +
    `rooms=${attributedRoomCount()} liveConns=${liveConns} rotations=${rotations} writes=${writes} t-${left}s`,
  );
  scheduleWrite(0);
  void flushRaw();
}, 5000);

// rotation pass: close a FEW duplicates so they reconnect to new rooms.
// Gentle on purpose — aggressive closing triggers rate-limit reconnect storms.
const MAX_CLOSE_PER_PASS = Math.max(4, Math.floor(args.conns / 15));
const rotateTimer = setInterval(() => {
  if (Date.now() >= deadline) return;
  const groups = findDuplicates();
  let closed = 0;
  // flatten duplicates: keep the one with most stages in each group
  const toClose = [];
  for (const group of groups) {
    if (group.length < 2) continue;
    group.sort((a, b) => (connStages.get(b)?.size || 0) - (connStages.get(a)?.size || 0));
    for (let i = 1; i < group.length; i++) toClose.push(group[i]);
  }
  // close at most MAX_CLOSE_PER_PASS per pass (prefer freshest = fewest stages)
  toClose.sort((a, b) => (connStages.get(a)?.size || 0) - (connStages.get(b)?.size || 0));
  for (const cid of toClose.slice(0, MAX_CLOSE_PER_PASS)) {
    const ctl = connCtl.get(cid);
    if (ctl) {
      ctl.close("rotate");
      closed++;
    }
  }
  if (closed > 0) {
    rotations++;
    console.log(`  [rotate] closed ${closed}/${toClose.length} duplicates (groups=${groups.length}, live=${connCtl.size})`);
  }
}, args.rotateEvery * 1000);

const slotResults = await Promise.all(
  Array.from({ length: args.conns }, async (_, slot) => {
    await new Promise((res) => setTimeout(res, slot * STAGGER_MS));
    if (Date.now() >= deadline) return;
    await runSlot(slot);
  }),
);

clearInterval(statTimer);
clearInterval(rotateTimer);
if (writeTimer) clearTimeout(writeTimer);
await writeNow();
await flushRaw();

const done = completedRows();
const liveRows = completedRows({ liveOnly: true });

console.log("\n===== DONE =====");
console.log(`slot attempts:  ${totalAttempts}`);
console.log(`rotations:      ${rotations}`);
console.log(`close reasons:  ${[...closeReasons.entries()].map(([k, v]) => `${k}=${v}`).join(" ")}`);
if (rttSamples.length) {
  const s = [...rttSamples].sort((a, b) => a - b);
  const q = (p) => s[Math.min(s.length - 1, Math.round(p * (s.length - 1)))];
  console.log(
    `guest RTT ms:   n=${s.length} min=${s[0]} p50=${q(0.5)} p90=${q(0.9)} p95=${q(0.95)} p99=${q(0.99)} max=${s[s.length - 1]}`,
  );
  console.log(`                (client-receipt clock: Guest send → first hub response; one sample per connection)`);
}
if (kxSeen.size) console.log(`kx seen:        ${[...kxSeen].join(", ")}`);
console.log(`rooms (attributed): ${attributedRoomCount()} (merges: ${roomMerges}, ids issued: ${nextRoomId - 1})`);
console.log(`rounds seen:    ${rounds.size}`);
console.log(`completed:      ${done.length} (this run: ${liveRows.length})`);
console.log(`file writes:    ${writes}`);
console.log(`output:         ${outPath}`);
if (alsoPath && alsoPath !== outPath) console.log(`cumulative:     ${alsoPath}`);

if (done.length) {
  const sorted = done.map((r) => r.stageId).sort((a, b) => a - b);
  const gaps = [];
  for (let i = 1; i < sorted.length; i++) gaps.push(sorted[i] - sorted[i - 1]);
  if (gaps.length) {
    gaps.sort((a, b) => a - b);
    console.log(`stageId gaps:   min=${gaps[0]} median=${gaps[Math.floor(gaps.length / 2)]} max=${gaps[gaps.length - 1]}`);
    const ones = gaps.filter((g) => g === 1).length;
    console.log(`consecutive (gap=1): ${ones}/${gaps.length}`);
    const span = sorted[sorted.length - 1] - sorted[0] + 1;
    console.log(`coverage:       ${sorted.length}/${span} = ${((sorted.length / span) * 100).toFixed(1)}% of span`);
  }
}

process.exit(0);
