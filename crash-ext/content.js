// MAIN world — hooks WebSocket + auto-writes CSV to a user-chosen folder.
// Columns: stageId, bets_amount, players_count, total_gain, crash_coef
//
// Behavior:
// - User picks a folder once (permission remembered)
// - Each page load / start → new timestamped file in that folder
// - File is rewritten after every completed round
// - First in-progress round at startup is skipped (incomplete)
// - Only rounds with crash_coef (finished) are written → all rows complete
(() => {
  const SEP = "\x1e";

  // ---------- event bus (top window) ----------
  let root = window;
  try {
    if (window.top && window.top !== window) root = window.top;
  } catch (e) {}

  const ensureStore = (w) => {
    if (!w.__crashEvents) {
      w.__crashEvents = [];
      w.__crashRounds = new Map();
      w.__crashOrder = [];
    }
  };
  ensureStore(root);
  ensureStore(window);

  const push = (obj) => {
    try {
      ensureStore(root);
      root.__crashEvents.push(obj);
    } catch (e) {
      ensureStore(window);
      window.__crashEvents.push(obj);
    }
    try {
      root.dispatchEvent(new CustomEvent("crash-collector-event", { detail: obj }));
    } catch (e) {}
  };

  // ---------- WebSocket hook (all frames) ----------
  if (!window.__crashContentHooked) {
    window.__crashContentHooked = true;
    const OrigWS = window.WebSocket;
    if (OrigWS) {
      const Wrapped = function (url, protocols) {
        const u = String(url);
        const sock = protocols === undefined ? new OrigWS(url) : new OrigWS(url, protocols);
        if (u.indexOf("sockets/crash") === -1) return sock;

        push({ kind: "connect", url: u, t: Date.now() });

        let buf = "";
        const drain = (text) => {
          buf += text;
          let idx;
          while ((idx = buf.indexOf(SEP)) !== -1) {
            const raw = buf.slice(0, idx);
            buf = buf.slice(idx + 1);
            if (!raw.trim()) continue;
            try {
              push({ kind: "msg", msg: JSON.parse(raw), t: Date.now() });
            } catch (e) {}
          }
        };

        const origAdd = sock.addEventListener.bind(sock);
        sock.addEventListener = (type, listener, opts) => {
          if (type === "message") {
            const wrapped = (ev) => {
              try {
                drain(typeof ev.data === "string" ? ev.data : "");
              } catch (e) {}
              return listener.call(sock, ev);
            };
            return origAdd(type, wrapped, opts);
          }
          return origAdd(type, listener, opts);
        };

        try {
          const desc = Object.getOwnPropertyDescriptor(OrigWS.prototype, "onmessage");
          if (desc && desc.set) {
            Object.defineProperty(sock, "onmessage", {
              configurable: true,
              get() {
                return desc.get.call(this);
              },
              set(fn) {
                desc.set.call(this, function (ev) {
                  try {
                    drain(typeof ev.data === "string" ? ev.data : "");
                  } catch (e) {}
                  return fn && fn.call(this, ev);
                });
              },
            });
          }
        } catch (e) {}

        return sock;
      };
      Wrapped.prototype = OrigWS.prototype;
      Wrapped.CONNECTING = OrigWS.CONNECTING;
      Wrapped.OPEN = OrigWS.OPEN;
      Wrapped.CLOSING = OrigWS.CLOSING;
      Wrapped.CLOSED = OrigWS.CLOSED;
      window.WebSocket = Wrapped;
    }
    push({ kind: "hooked", frame: location.href, t: Date.now() });
  }

  // ---------- only top frame: aggregation + file + UI ----------
  if (window !== root) return;
  if (root.__crashUiInstalled) return;
  root.__crashUiInstalled = true;

  const COLUMNS = ["stageId", "bets_amount", "players_count", "total_gain", "crash_coef"];
  const rounds = root.__crashRounds;
  const order = root.__crashOrder;

  let skipId = null;          // first incomplete round at startup → ignore
  let dirHandle = null;       // FileSystemDirectoryHandle
  let fileName = null;        // current file for this session
  let sessionActive = false;
  let writes = 0;
  let lastError = "";

  // ----- IndexedDB: remember folder -----
  const idbSet = (key, val) =>
    new Promise((resolve, reject) => {
      const rq = indexedDB.open("crash-collector-db", 1);
      rq.onupgradeneeded = () => rq.result.createObjectStore("kv");
      rq.onsuccess = () => {
        const db = rq.result;
        const tx = db.transaction("kv", "readwrite");
        tx.objectStore("kv").put(val, key);
        tx.oncomplete = () => {
          db.close();
          resolve();
        };
        tx.onerror = () => reject(tx.error);
      };
      rq.onerror = () => reject(rq.error);
    });

  const idbGet = (key) =>
    new Promise((resolve, reject) => {
      const rq = indexedDB.open("crash-collector-db", 1);
      rq.onupgradeneeded = () => rq.result.createObjectStore("kv");
      rq.onsuccess = () => {
        const db = rq.result;
        const tx = db.transaction("kv", "readonly");
        const get = tx.objectStore("kv").get(key);
        get.onsuccess = () => {
          db.close();
          resolve(get.result);
        };
        get.onerror = () => reject(get.error);
      };
      rq.onerror = () => reject(rq.error);
    });

  // ----- rows -----
  const ensure = (id) => {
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
      });
      order.push(id);
    }
    return rounds.get(id);
  };

  // First live round seen while still incomplete → skip forever
  const markSkipIfNeeded = (id) => {
    if (skipId !== null) return;
    const row = rounds.get(id);
    if (row && row.crash_coef == null) skipId = id;
  };

  const handle = (target, args) => {
    const a = Array.isArray(args) ? args[0] : args;
    if (!a || typeof a !== "object") return;
    const id = a.l != null ? a.l : a.stageId;
    const row = ensure(id);
    if (!row) return;
    row._events++;

    switch (target) {
      case "OnStage":
        markSkipIfNeeded(id);
        break;
      case "OnBetting":
        markSkipIfNeeded(id);
        if (a.bid != null) row.bets_amount = a.bid;
        if (a.n != null) row.players_count = a.n;
        if (a.won != null) row.total_gain = a.won;
        break;
      case "OnStart":
        markSkipIfNeeded(id);
        break;
      case "OnBets":
        markSkipIfNeeded(id);
        if (a.bid != null) row.bets_amount = a.bid;
        if (a.n != null) row.players_count = a.n;
        break;
      case "OnCashouts":
        if (a.won != null) row.total_gain = a.won;
        if (a.n != null) row.players_count = a.n;
        break;
      case "OnCrash":
        if (a.f != null) row.crash_coef = a.f;
        // Do NOT force total_gain=0 here — OnCashouts may arrive after OnCrash.
        break;
      case "OnResult":
        if (a.f != null) row.crash_coef = a.f;
        break;
      case "OnRegistration":
        if (a.l != null) {
          const cur = ensure(a.l);
          if (cur) {
            if (a.bid != null) cur.bets_amount = a.bid;
            if (a.n != null) cur.players_count = a.n;
            if (a.won != null) cur.total_gain = a.won;
            if (a.p != null) cur.crash_coef = a.p;
          }
        }
        if (Array.isArray(a.h)) {
          for (const h of a.h) {
            if (!h || h.l == null) continue;
            const hr = ensure(h.l);
            if (!hr) continue;
            if (h.f != null) hr.crash_coef = h.f;
          }
        }
        break;
    }

    // A round just finished → wait so late OnCashouts can arrive, then flush
    if (row.crash_coef != null && sessionActive) {
      scheduleWrite(1500);
    }
  };

  // ----- live Vuex snapshot (fills total_gain etc. during the round) -----
  const pollVuex = () => {
    try {
      const f = document.querySelector('iframe[src*="games-frame"]');
      if (!f || !f.contentWindow) return;
      const doc = f.contentWindow.document;
      const app = doc.querySelector("#app") || doc.body;
      if (!app || !app.__vue_app__) return;
      const st = app.__vue_app__.config.globalProperties.$store.state.crash;
      if (!st || st.stageId == null) return;
      const row = ensure(st.stageId);
      if (!row) return;
      // live values — always overwrite (they grow during the round)
      if (st.betsAmount != null) row.bets_amount = st.betsAmount;
      if (st.countAllPlayers != null) row.players_count = st.countAllPlayers;
      const gainWas = row.total_gain;
      if (st.totalGain != null) row.total_gain = st.totalGain;
      // if crash already recorded but gain was missing, Vuex just filled it → flush
      if (row.crash_coef != null && gainWas == null && row.total_gain != null && sessionActive) {
        scheduleWrite(200);
      }
      // keep file fresh while round is running
      if (sessionActive && row.crash_coef == null) {
        scheduleWrite(500);
      }
    } catch (e) {
      // iframe not ready yet — ignore
    }
  };
  setInterval(pollVuex, 500);

  // ----- CSV -----
  const esc = (v) => (v == null ? "" : String(v));

  const writableRows = () =>
    order
      .map((id) => rounds.get(id))
      .filter((r) => {
        if (!r || r.stageId === skipId) return false;
        if (r.crash_coef == null) return false;
        // last-resort: completed round with unknown gain → 0
        if (r.total_gain == null) r.total_gain = 0;
        return true;
      })
      .sort((a, b) => a.stageId - b.stageId); // ascending by stageId

  const toCSV = () => {
    const lines = [COLUMNS.join(",")];
    for (const r of writableRows()) {
      lines.push(COLUMNS.map((c) => esc(r[c])).join(","));
    }
    return lines.join("\n") + "\n";
  };

  const newFileName = () => {
    const d = new Date();
    const p = (n) => String(n).padStart(2, "0");
    return `crash_${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}_${p(d.getHours())}-${p(d.getMinutes())}-${p(d.getSeconds())}.csv`;
  };

  const writeFile = async () => {
    if (!dirHandle || !fileName) return;
    try {
      const perm = await dirHandle.queryPermission({ mode: "readwrite" });
      if (perm !== "granted") {
        lastError = "folder permission lost";
        sessionActive = false;
        updatePanel();
        return;
      }
      const fh = await dirHandle.getFileHandle(fileName, { create: true });
      const w = await fh.createWritable();
      await w.write(toCSV());
      await w.close();
      writes++;
      lastError = "";
      updatePanel();
    } catch (e) {
      lastError = String(e && e.message ? e.message : e);
      updatePanel();
    }
  };

  let writeTimer = null;
  let writeDelay = 300;
  const scheduleWrite = (delay) => {
    if (delay != null) writeDelay = delay;
    if (writeTimer) {
      // extend wait if a longer delay is requested
      clearTimeout(writeTimer);
    }
    writeTimer = setTimeout(() => {
      writeTimer = null;
      writeFile();
    }, writeDelay);
  };

  // ----- session start: new file in same folder -----
  const startSessionWith = async (handle) => {
    dirHandle = handle;
    fileName = newFileName();
    sessionActive = true;
    skipId = null;
    // reset rounds from previous session on this page? keep if same page load
    await idbSet("dirHandle", handle);
    await writeFile(); // header + any complete history rows
    updatePanel();
  };

  const tryResume = async () => {
    try {
      const saved = await idbGet("dirHandle");
      if (!saved) {
        updatePanel();
        return;
      }
      const perm = await saved.queryPermission({ mode: "readwrite" });
      if (perm === "granted") {
        await startSessionWith(saved);
      } else {
        dirHandle = saved;
        lastError = "click Grant to allow folder writes";
        updatePanel();
      }
    } catch (e) {
      lastError = String(e && e.message ? e.message : e);
      updatePanel();
    }
  };

  const chooseFolder = async () => {
    try {
      const handle = await window.showDirectoryPicker({ mode: "readwrite" });
      await startSessionWith(handle);
    } catch (e) {
      lastError = e && e.name === "AbortError" ? "picker cancelled" : String(e);
      updatePanel();
    }
  };

  const grantFolder = async () => {
    try {
      if (!dirHandle) return chooseFolder();
      const perm = await dirHandle.requestPermission({ mode: "readwrite" });
      if (perm === "granted") {
        await startSessionWith(dirHandle);
      } else {
        lastError = "permission denied";
        updatePanel();
      }
    } catch (e) {
      lastError = String(e && e.message ? e.message : e);
      updatePanel();
    }
  };

  // ----- manual download fallback -----
  const download = () => {
    const name = fileName || newFileName();
    const blob = new Blob(["﻿" + toCSV()], { type: "text/csv;charset=utf-8" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = name;
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 5000);
    return name;
  };

  root.crashCollector = {
    rows: writableRows,
    toCSV,
    exportCSV: download,
    status: () => ({
      rounds: order.length,
      saved: writableRows().length,
      skipped: skipId,
      events: (root.__crashEvents || []).length,
      file: sessionActive ? fileName : null,
      folder: dirHandle ? dirHandle.name : null,
      writes,
      error: lastError,
      last: writableRows().slice(-3).map((r) => ({
        stageId: r.stageId,
        coef: r.crash_coef,
        bets: r.bets_amount,
        n: r.players_count,
        gain: r.total_gain,
      })),
    }),
  };

  root.addEventListener("crash-collector-event", (ev) => {
    const o = ev.detail;
    if (!o || o.kind !== "msg") return;
    const msg = o.msg;
    if (msg && msg.type === 1 && msg.target) {
      handle(msg.target, msg.arguments);
    }
  });

  // ----- UI -----
  const style = document.createElement("style");
  style.textContent = `
    #crash-collector-panel {
      position: fixed; right: 12px; bottom: 12px; z-index: 2147483646;
      font: 12px/1.4 system-ui, sans-serif; color: #e8e8e8;
      background: rgba(15,18,28,.92); border: 1px solid #2a3350;
      border-radius: 10px; padding: 10px 12px; width: 280px;
      box-shadow: 0 8px 24px rgba(0,0,0,.45); direction: ltr;
    }
    #crash-collector-panel h4 { margin: 0 0 6px; font-size: 12px; color: #7aa2ff; }
    #crash-collector-panel .row { display: flex; justify-content: space-between; margin: 2px 0; gap: 8px; }
    #crash-collector-panel .muted { color: #8892b0; }
    #crash-collector-panel .val { text-align: right; word-break: break-all; }
    #crash-collector-panel .err { color: #ff7b7b; font-size: 11px; margin-top: 4px; }
    #crash-collector-panel .ok { color: #5dd99a; font-size: 11px; margin-top: 4px; }
    #crash-collector-panel button {
      margin-top: 6px; width: 100%; padding: 6px 8px; border-radius: 6px;
      border: 1px solid #3d4a75; background: #1c2440; color: #dce4ff; cursor: pointer;
    }
    #crash-collector-panel button:hover { background: #273156; }
    #crash-collector-panel button.primary { background: #2a4a2e; border-color: #3f7a48; }
    #crash-collector-panel button.primary:hover { background: #355e3b; }
    #crash-collector-panel .toggle {
      position: absolute; top: 6px; right: 8px; border: 0; background: none;
      color: #8892b0; width: auto; margin: 0; padding: 0 4px; font-size: 14px;
    }
    #crash-collector-panel.min .body { display: none; }
    #crash-collector-panel.min { width: auto; padding: 6px 10px; }
  `;
  document.documentElement.appendChild(style);

  const panel = document.createElement("div");
  panel.id = "crash-collector-panel";
  panel.innerHTML = `
    <button class="toggle" title="minimize">–</button>
    <h4>Crash Collector</h4>
    <div class="body">
      <div class="row"><span class="muted">folder</span><span class="val" data-k="folder">—</span></div>
      <div class="row"><span class="muted">file</span><span class="val" data-k="file">—</span></div>
      <div class="row"><span class="muted">saved rows</span><span class="val" data-k="saved">0</span></div>
      <div class="row"><span class="muted">skipped 1st</span><span class="val" data-k="skipped">—</span></div>
      <div class="row"><span class="muted">writes</span><span class="val" data-k="writes">0</span></div>
      <div class="row"><span class="muted">last coef</span><span class="val" data-k="lastCoef">—</span></div>
      <div data-k="msg"></div>
      <button data-act="folder" class="primary">Choose folder…</button>
      <button data-act="grant" hidden>Grant folder access</button>
      <button data-act="export">Download CSV (manual)</button>
    </div>
  `;
  document.documentElement.appendChild(panel);

  panel.querySelector(".toggle").addEventListener("click", () => {
    panel.classList.toggle("min");
  });
  // Choose folder / New file now (same button, behavior from updatePanel)
  panel.querySelector('[data-act="folder"]').addEventListener("click", async () => {
    if (sessionActive && dirHandle) {
      // restart: new timestamped file, skip first round again
      fileName = newFileName();
      skipId = null;
      await writeFile();
      updatePanel();
    } else {
      await chooseFolder();
    }
  });
  panel.querySelector('[data-act="grant"]').addEventListener("click", grantFolder);
  panel.querySelector('[data-act="export"]').addEventListener("click", () => {
    const name = download();
    const btn = panel.querySelector('[data-act="export"]');
    btn.textContent = "Saved: " + name.slice(0, 28) + "…";
    setTimeout(() => {
      btn.textContent = "Download CSV (manual)";
    }, 2500);
  });

  function updatePanel() {
    const st = root.crashCollector.status();
    panel.querySelector('[data-k="folder"]').textContent = st.folder || "—";
    panel.querySelector('[data-k="file"]').textContent = st.file || "—";
    panel.querySelector('[data-k="saved"]').textContent = st.saved;
    panel.querySelector('[data-k="skipped"]').textContent = st.skipped != null ? st.skipped : "—";
    panel.querySelector('[data-k="writes"]').textContent = st.writes;
    const last = st.last[st.last.length - 1];
    panel.querySelector('[data-k="lastCoef"]').textContent =
      last && last.coef != null ? last.coef + "x" : "—";

    const msg = panel.querySelector('[data-k="msg"]');
    const grantBtn = panel.querySelector('[data-act="grant"]');
    const folderBtn = panel.querySelector('[data-act="folder"]');

    if (st.error) {
      msg.innerHTML = '<div class="err"></div>';
      msg.firstChild.textContent = st.error;
    } else if (st.file) {
      msg.innerHTML = '<div class="ok">auto-writing ✓</div>';
    } else {
      msg.innerHTML = "";
    }

    if (!st.folder) {
      folderBtn.hidden = false;
      folderBtn.textContent = "Choose folder…";
      grantBtn.hidden = true;
    } else if (!st.file) {
      folderBtn.hidden = true;
      grantBtn.hidden = false;
    } else {
      folderBtn.hidden = false;
      folderBtn.textContent = "New file now";
      grantBtn.hidden = true;
    }
  }

  updatePanel();
  tryResume();
})();
