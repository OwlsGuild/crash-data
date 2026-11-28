/**
 * 1xBet Crash — live round data collector → CSV
 *
 * Two modes:
 *   1) Standalone: connects to SignalR WebSocket directly (tries with/without token)
 *   2) Browser:    run collectFromBrowser() snippet in DevTools on the game page
 *
 * Usage (standalone):
 *   node crash-live-collector.mjs [--out crash_rounds.csv] [--minutes 10]
 *
 * Usage (browser console):
 *   paste the BROWSER_SNIPPET below into DevTools console on https://ir.1xbet.com/fa/games/crash
 *   then: crashCollector.start();  crashCollector.exportCSV();
 */

import { writeFile, appendFileSync, existsSync, readFileSync } from "node:fs";
import { parseArgs } from "node:util";

// ---------------------------------------------------------------------------
// CSV schema — one row per round (stageId)
// ---------------------------------------------------------------------------
const COLUMNS = [
  "stageId",
  "nextStageId",
  "status",              // 0 planned … 5 closed
  "statusName",
  "t_waiting_ms",        // OnStage received
  "t_betting_ms",        // OnBetting received
  "t_start_ms",          // OnStart received
  "t_crash_ms",          // OnCrash received
  "t_end_ms",            // round considered finished
  "betting_seconds",     // a from OnBetting
  "betting_delay",       // w from OnBetting
  "bets_amount",         // bid — total money in round
  "players_count",       // n
  "total_gain",          // won — total cashed out
  "crash_coef",          // f — final multiplier
  "start_ts",            // ts from OnStart
  "players_json",        // q — snapshot of players (compact)
  "results_json",        // OnResult payloads for this round
  "cashouts_json",       // OnCashouts payload extras
  "bets_events_count",
  "raw_events_count",
];

const STATUS_NAMES = {
  0: "planned",
  1: "waiting",
  2: "accepting_bets",
  3: "started",
  4: "ended",
  5: "closed",
};

function csvEscape(v) {
  if (v === null || v === undefined) return "";
  const s = typeof v === "object" ? JSON.stringify(v) : String(v);
  if (/[",\n\r]/.test(s)) return `"${s.replace(/"/g, '""')}"`;
  return s;
}

function rowToCsv(row) {
  return COLUMNS.map((c) => csvEscape(row[c])).join(",");
}

// ---------------------------------------------------------------------------
// Round aggregator
// ---------------------------------------------------------------------------
class RoundAggregator {
  constructor() {
    this.rounds = new Map(); // stageId -> row
    this.order = [];
  }

  _ensure(stageId) {
    const id = Number(stageId);
    if (!this.rounds.has(id)) {
      this.rounds.set(id, {
        stageId: id,
        nextStageId: null,
        status: null,
        statusName: "",
        t_waiting_ms: null,
        t_betting_ms: null,
        t_start_ms: null,
        t_crash_ms: null,
        t_end_ms: null,
        betting_seconds: null,
        betting_delay: null,
        bets_amount: null,
        players_count: null,
        total_gain: null,
        crash_coef: null,
        start_ts: null,
        players_json: null,
        results_json: [],
        cashouts_json: [],
        bets_events_count: 0,
        raw_events_count: 0,
      });
      this.order.push(id);
    }
    return this.rounds.get(id);
  }

  handleEvent(target, args, now = Date.now()) {
    const a = Array.isArray(args) ? args[0] : args;
    if (!a || typeof a !== "object") return;
    const id = a.l ?? a.stageId;
    if (id == null) return;
    const row = this._ensure(id);
    row.raw_events_count++;

    switch (target) {
      case "OnStage": {
        row.status = 1;
        row.statusName = STATUS_NAMES[1];
        row.nextStageId = a.ln ?? row.nextStageId;
        row.t_waiting_ms = now;
        break;
      }
      case "OnBetting": {
        row.status = 2;
        row.statusName = STATUS_NAMES[2];
        row.t_betting_ms = now;
        if (a.a != null) row.betting_seconds = a.a;
        if (a.w != null) row.betting_delay = a.w;
        if (a.bid != null) row.bets_amount = a.bid;
        if (a.n != null) row.players_count = a.n;
        if (a.won != null) row.total_gain = a.won;
        break;
      }
      case "OnStart": {
        row.status = 3;
        row.statusName = STATUS_NAMES[3];
        row.t_start_ms = now;
        if (a.ts != null) row.start_ts = a.ts;
        if (a.f != null && a.f !== 0) row.crash_coef = a.f; // rare early crash
        break;
      }
      case "OnBets": {
        if (a.bid != null) row.bets_amount = a.bid;
        if (a.n != null) row.players_count = a.n;
        if (Array.isArray(a.q)) {
          row.players_json = a.q.slice(0, 100).map((p) => ({
            i: p.i ?? p.userId,
            b: p.b ?? p.betAmount,
            k: p.k ?? p.coefficient,
            w: p.w ?? p.winningAmount,
          }));
        }
        row.bets_events_count++;
        break;
      }
      case "OnCashouts": {
        if (a.won != null) row.total_gain = a.won;
        if (a.n != null) row.players_count = a.n;
        if (Array.isArray(a.q)) {
          // keep only winners for compactness
          const winners = a.q.filter((p) => (p.w ?? p.winningAmount) > 0);
          row.cashouts_json = winners.slice(0, 50).map((p) => ({
            i: p.i ?? p.userId,
            k: p.k ?? p.coefficient,
            w: p.w ?? p.winningAmount,
          }));
        }
        break;
      }
      case "OnCrash": {
        row.status = 4;
        row.statusName = STATUS_NAMES[4];
        row.t_crash_ms = now;
        if (a.f != null) row.crash_coef = a.f;
        row.t_end_ms = now;
        break;
      }
      case "OnResult": {
        row.results_json.push({
          i: a.i,
          f: a.f,
          k: a.k,
          win: a.win,
          t: a.t,
        });
        if (row.crash_coef == null && a.f != null) row.crash_coef = a.f;
        break;
      }
      case "OnRegistration": {
        // bulk history + current state
        if (a.l != null) {
          const cur = this._ensure(a.l);
          if (a.s != null) {
            cur.status = a.s;
            cur.statusName = STATUS_NAMES[a.s] ?? String(a.s);
          }
          if (a.bid != null) cur.bets_amount = a.bid;
          if (a.n != null) cur.players_count = a.n;
          if (a.won != null) cur.total_gain = a.won;
          if (a.p != null) cur.crash_coef = a.p;
          if (a.ln != null) cur.nextStageId = a.ln;
        }
        // historical rounds in h[]
        if (Array.isArray(a.h)) {
          for (const h of a.h) {
            if (h?.l == null) continue;
            const hr = this._ensure(h.l);
            if (h.f != null) hr.crash_coef = h.f;
            if (h.t != null) hr.start_ts = h.t;
            hr.statusName = hr.statusName || "history";
            hr.results_json.push({ source: "registration_history", ...h });
          }
        }
        break;
      }
      default:
        break;
    }
  }

  rows() {
    return this.order.map((id) => this.rounds.get(id));
  }

  toCsv() {
    const lines = [COLUMNS.join(",")];
    for (const r of this.rows()) lines.push(rowToCsv(r));
    return lines.join("\n") + "\n";
  }
}

// ---------------------------------------------------------------------------
// SignalR wire protocol (JSON hub protocol, record separator 0x1e)
// ---------------------------------------------------------------------------
const SEP = "\x1e";

function parseSignalRBuffer(buf, onMessage) {
  let idx;
  while ((idx = buf.indexOf(SEP)) !== -1) {
    const raw = buf.slice(0, idx);
    buf = buf.slice(idx + 1);
    if (!raw.trim()) continue;
    try {
      onMessage(JSON.parse(raw));
    } catch {
      /* ignore partial/bad */
    }
  }
  return buf;
}

// ---------------------------------------------------------------------------
// Standalone WebSocket mode
// ---------------------------------------------------------------------------
async function runStandalone({ out, minutes, query, token }) {
  const agg = new RoundAggregator();
  const urls = [];
  const base = "wss://ir.1xbet.com/games-frame/sockets/crash";
  const qs = new URLSearchParams({ lng: "fa", v: "1.5", ...query });
  if (token) qs.set("access_token", token);
  urls.push(`${base}?${qs}`);

  const deadline = Date.now() + minutes * 60_000;
  let headers = {
    Origin: "https://ir.1xbet.com",
    "User-Agent":
      "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/152.0.0.0 Safari/537.36",
  };

  // Node undici WebSocket supports options as 2nd arg in recent Node
  let ws;
  try {
    ws = new WebSocket(urls[0], { headers });
  } catch {
    ws = new WebSocket(urls[0]);
  }

  let buffer = "";
  let handshake = false;
  let closedByServer = false;

  const writeCsv = () => {
    writeFile(out, agg.toCsv(), (err) => {
      if (err) console.error("write error", err);
      else console.log(`wrote ${out} (${agg.rows().length} rounds)`);
    });
  };

  const timer = setInterval(writeCsv, 5000);
  const stopTimer = setTimeout(() => {
    console.log("time limit reached");
    try { ws.close(); } catch {}
  }, minutes * 60_000);

  ws.addEventListener("open", () => {
    console.log("WS open:", urls[0]);
    ws.send(JSON.stringify({ protocol: "json", version: 1 }) + SEP);
  });

  ws.addEventListener("message", (ev) => {
    buffer = parseSignalRBuffer(buffer + ev.data, (msg) => {
      if (!handshake && msg && typeof msg === "object" && Object.keys(msg).length === 0) {
        handshake = true;
        console.log("handshake ok — invoking Guest");
        ws.send(
          JSON.stringify({
            type: 1,
            target: "Guest",
            arguments: [{ activity: 30, currency: 31 }],
          }) + SEP,
        );
        return;
      }
      if (msg.type === 7) {
        closedByServer = true;
        console.log("server closed connection (type 7)");
        return;
      }
      // server event: type 1 with target
      if (msg.type === 1 && msg.target) {
        console.log("event", msg.target, "args0 keys:", msg.arguments?.[0] && Object.keys(msg.arguments[0]).join(","));
        agg.handleEvent(msg.target, msg.arguments, Date.now());
      }
      // invocation completion
      if (msg.type === 3) {
        console.log("completion", msg.target ?? "", msg.error ?? "ok");
      }
    });
  });

  ws.addEventListener("error", (e) => console.error("WS error", e.message || e));
  ws.addEventListener("close", (ev) => {
    clearInterval(timer);
    clearTimeout(stopTimer);
    writeCsv();
    console.log("closed", ev.code, closedByServer ? "(server)" : "(client)");
    if (closedByServer && !agg.rows().length) {
      console.log(
        "\n[!] Server rejected standalone connection.\n" +
          "    Use BROWSER MODE instead: open the game in a browser,\n" +
          "    paste BROWSER_SNIPPET into DevTools console, then:\n" +
          "      crashCollector.start()\n" +
          "      crashCollector.exportCSV()\n",
      );
    }
    process.exit(0);
  });
}

// ---------------------------------------------------------------------------
// BROWSER SNIPPET — paste into DevTools on the crash game page
// ---------------------------------------------------------------------------
const BROWSER_SNIPPET = String.raw`
(() => {
  if (window.crashCollector) { console.log("already installed"); return window.crashCollector; }

  const SEP = "\x1e";
  const STATUS = {0:"planned",1:"waiting",2:"accepting_bets",3:"started",4:"ended",5:"closed"};
  const COLUMNS = ["stageId","nextStageId","status","statusName","t_waiting_ms","t_betting_ms","t_start_ms","t_crash_ms","t_end_ms","betting_seconds","betting_delay","bets_amount","players_count","total_gain","crash_coef","start_ts","players_json","results_json","cashouts_json","bets_events_count","raw_events_count"];

  const rounds = new Map();
  const order = [];
  const ensure = (id) => {
    id = Number(id);
    if (!rounds.has(id)) {
      rounds.set(id, {
        stageId: id, nextStageId: null, status: null, statusName: "",
        t_waiting_ms: null, t_betting_ms: null, t_start_ms: null, t_crash_ms: null, t_end_ms: null,
        betting_seconds: null, betting_delay: null, bets_amount: null, players_count: null,
        total_gain: null, crash_coef: null, start_ts: null, players_json: null,
        results_json: [], cashouts_json: [], bets_events_count: 0, raw_events_count: 0,
      });
      order.push(id);
    }
    return rounds.get(id);
  };

  const handle = (target, args, now = Date.now()) => {
    const a = Array.isArray(args) ? args[0] : args;
    if (!a || typeof a !== "object") return;
    const id = a.l ?? a.stageId;
    if (id == null) return;
    const row = ensure(id);
    row.raw_events_count++;
    switch (target) {
      case "OnStage":
        row.status = 1; row.statusName = STATUS[1]; row.t_waiting_ms = now;
        if (a.ln != null) row.nextStageId = a.ln;
        break;
      case "OnBetting":
        row.status = 2; row.statusName = STATUS[2]; row.t_betting_ms = now;
        if (a.a != null) row.betting_seconds = a.a;
        if (a.w != null) row.betting_delay = a.w;
        if (a.bid != null) row.bets_amount = a.bid;
        if (a.n != null) row.players_count = a.n;
        if (a.won != null) row.total_gain = a.won;
        break;
      case "OnStart":
        row.status = 3; row.statusName = STATUS[3]; row.t_start_ms = now;
        if (a.ts != null) row.start_ts = a.ts;
        if (a.f) row.crash_coef = a.f;
        break;
      case "OnBets":
        if (a.bid != null) row.bets_amount = a.bid;
        if (a.n != null) row.players_count = a.n;
        if (Array.isArray(a.q)) row.players_json = a.q.slice(0, 80);
        row.bets_events_count++;
        break;
      case "OnCashouts":
        if (a.won != null) row.total_gain = a.won;
        if (a.n != null) row.players_count = a.n;
        if (Array.isArray(a.q)) row.cashouts_json = a.q.filter(p => (p.w ?? p.winningAmount) > 0).slice(0, 50);
        break;
      case "OnCrash":
        row.status = 4; row.statusName = STATUS[4]; row.t_crash_ms = now; row.t_end_ms = now;
        if (a.f != null) row.crash_coef = a.f;
        break;
      case "OnResult":
        row.results_json.push({ i: a.i, f: a.f, k: a.k, win: a.win, t: a.t });
        if (row.crash_coef == null && a.f != null) row.crash_coef = a.f;
        break;
      case "OnRegistration":
        if (a.l != null) {
          const cur = ensure(a.l);
          if (a.s != null) { cur.status = a.s; cur.statusName = STATUS[a.s] ?? String(a.s); }
          if (a.bid != null) cur.bets_amount = a.bid;
          if (a.n != null) cur.players_count = a.n;
          if (a.won != null) cur.total_gain = a.won;
          if (a.p != null) cur.crash_coef = a.p;
          if (a.ln != null) cur.nextStageId = a.ln;
        }
        if (Array.isArray(a.h)) {
          for (const h of a.h) {
            if (h?.l == null) continue;
            const hr = ensure(h.l);
            if (h.f != null) hr.crash_coef = h.f;
            if (h.t != null) hr.start_ts = h.t;
            hr.statusName = hr.statusName || "history";
            hr.results_json.push({ source: "registration_history", ...h });
          }
        }
        break;
    }
  };

  // ---- hook WebSocket (main world) ----
  const OrigWS = window.WebSocket;
  const Wrapped = function (url, protocols) {
    console.log("[crashCollector] WS connect:", String(url));
    const sock = protocols === undefined ? new OrigWS(url) : new OrigWS(url, protocols);
    if (!String(url).includes("sockets/crash")) return sock;
    let buf = "";
    let hs = false;
    const origAdd = sock.addEventListener.bind(sock);
    sock.addEventListener = (type, listener, opts) => {
      if (type === "message") {
        const wrapped = (ev) => {
          try {
            buf += ev.data;
            let idx;
            while ((idx = buf.indexOf(SEP)) !== -1) {
              const raw = buf.slice(0, idx);
              buf = buf.slice(idx + 1);
              if (!raw.trim()) continue;
              const msg = JSON.parse(raw);
              if (!hs && msg && typeof msg === "object" && Object.keys(msg).length === 0) {
                hs = true;
                console.log("[crashCollector] handshake ok — will capture events");
              }
              if (msg && msg.type === 1 && msg.target) {
                handle(msg.target, msg.arguments, Date.now());
                console.log("[crashCollector]", msg.target, "stage=", msg.arguments?.[0]?.l, "f=", msg.arguments?.[0]?.f);
              }
            }
          } catch (e) {}
          return listener.call(sock, ev);
        };
        return origAdd(type, wrapped, opts);
      }
      return origAdd(type, listener, opts);
    };
    return sock;
  };
  Wrapped.prototype = OrigWS.prototype;
  Wrapped.CONNECTING = OrigWS.CONNECTING;
  Wrapped.OPEN = OrigWS.OPEN;
  Wrapped.CLOSING = OrigWS.CLOSING;
  Wrapped.CLOSED = OrigWS.CLOSED;
  window.WebSocket = Wrapped;

  // ---- also hook Vuex commits as backup ----
  try {
    const iframe = document.querySelector('iframe[src*="games-frame"]');
    const app = iframe.contentWindow.document.querySelector("#app") || iframe.contentWindow.document.body;
    const store = app.__vue_app__.config.globalProperties.$store;
    const origCommit = store.commit.bind(store);
    store.commit = (type, payload, options) => {
      try {
        if (/setCoefChange|setStageStatusId|setHistory|setBetsAmount|setCountAllPlayers|setTotalGain|setStageId|setNextStageId|setGainCoef/.test(type)) {
          console.log("[crashCollector] commit", type, payload);
        }
      } catch (e) {}
      return origCommit(type, payload, options);
    };
    console.log("[crashCollector] Vuex commit hook installed");
  } catch (e) {
    console.warn("[crashCollector] Vuex hook failed:", e);
  }

  const esc = (v) => {
    if (v == null) return "";
    const s = typeof v === "object" ? JSON.stringify(v) : String(v);
    return /[",\n\r]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
  };

  const api = {
    start() { console.log("[crashCollector] already hooked; just wait for rounds. current rounds:", order.length); return order.length; },
    status() {
      return order.slice(-5).map((id) => {
        const r = rounds.get(id);
        return { stageId: id, status: r.statusName, coef: r.crash_coef, bets: r.bets_amount, n: r.players_count };
      });
    },
    rows() { return order.map((id) => rounds.get(id)); },
    toCSV() {
      const lines = [COLUMNS.join(",")];
      for (const id of order) {
        const r = rounds.get(id);
        lines.push(COLUMNS.map((c) => esc(r[c])).join(","));
      }
      return lines.join("\n") + "\n";
    },
    exportCSV(filename) {
      filename = filename || "crash_rounds_" + new Date().toISOString().replace(/[:.]/g, "-") + ".csv";
      const blob = new Blob([this.toCSV()], { type: "text/csv;charset=utf-8" });
      const a = document.createElement("a");
      a.href = URL.createObjectURL(blob);
      a.download = filename;
      a.click();
      URL.revokeObjectURL(a.href);
      console.log("[crashCollector] exported", filename, "rows=", order.length);
      return order.length;
    },
    copy() { return this.toCSV(); },
  };

  window.crashCollector = api;
  console.log("%c[crashCollector] installed", "color:#0f0;font-weight:bold");
  console.log("  crashCollector.status()   — last rounds");
  console.log("  crashCollector.exportCSV() — download CSV");

  // Force reconnect so a NEW WebSocket goes through our hook
  // (existing connection was opened before the hook).
  try {
    const frameDoc = document.querySelector('iframe[src*="games-frame"]').contentWindow.document;
    const fire = (state) => {
      try {
        Object.defineProperty(frameDoc, "visibilityState", { configurable: true, get: () => state });
      } catch (e) {}
      frameDoc.dispatchEvent(new Event("visibilitychange"));
    };
    fire("hidden");
    setTimeout(() => fire("visible"), 5500);
    console.log("[crashCollector] forcing reconnect in ~6s (visibility cycle)…");
  } catch (e) {
    console.warn("[crashCollector] reconnect trigger failed:", e);
  }

  // Vuex state poller as backup (works even without WS hook)
  if (!window.__crashPoll) {
    window.__crashPoll = setInterval(() => {
      try {
        const iframe = document.querySelector('iframe[src*="games-frame"]');
        const app = iframe.contentWindow.document.querySelector("#app") || iframe.contentWindow.document.body;
        const st = app.__vue_app__.config.globalProperties.$store.state.crash;
        const id = st.stageId;
        if (id == null) return;
        const row = ensure(id);
        if (st.betsAmount != null) row.bets_amount = st.betsAmount;
        if (st.countAllPlayers != null) row.players_count = st.countAllPlayers;
        if (st.totalGain != null) row.total_gain = st.totalGain;
        if (st.nextStageId != null) row.nextStageId = st.nextStageId;
        if (st.gainCoef != null && row.crash_coef == null && st.stageStatusId === 4) {
          /* gainCoef is not crash point */
        }
        if (st.stageStatusId != null) {
          row.status = st.stageStatusId;
          row.statusName = STATUS[st.stageStatusId] ?? String(st.stageStatusId);
        }
      } catch (e) {}
    }, 1000);
    console.log("[crashCollector] Vuex poller started (1s)");
  }

  return api;
})();
`;

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------
const { values } = parseArgs({
  options: {
    out: { type: "string", default: "crash_rounds.csv" },
    minutes: { type: "string", default: "10" },
    query: { type: "string", default: "" }, // e.g. "co=85&cu=31&wh=55"
    token: { type: "string", default: "" },
    snippet: { type: "boolean", default: false },
  },
});

if (values.snippet) {
  console.log(BROWSER_SNIPPET);
  process.exit(0);
}

const query = {};
if (values.query) {
  for (const [k, v] of new URLSearchParams(values.query)) query[k] = v;
}

console.log("1xBet Crash live collector");
console.log("  out    :", values.out);
console.log("  minutes:", values.minutes);
console.log("  query  :", query);
console.log("  token  :", values.token ? "(set)" : "(none)");
console.log("");
console.log("Tip: if standalone WS is rejected by server, run with --snippet");
console.log("     and paste the output into the game page console.\n");

await runStandalone({
  out: values.out,
  minutes: Number(values.minutes) || 10,
  query,
  token: values.token || undefined,
});
