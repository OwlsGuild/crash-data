#!/usr/bin/env python3
"""
1xBet Crash — live round data collector (Selenium) → CSV

Captures SignalR WebSocket frames from the game iframe (same-origin),
aggregates one row per round, writes CSV.

Requirements:
    pip install selenium
    Chrome/Edge installed

Usage:
    python crash_collector.py                          # 5 minutes, crash_rounds.csv
    python crash_collector.py --minutes 15 --out data.csv
    python crash_collector.py --headless               # no visible browser
    python crash_collector.py --url https://ir.1xbet.com/fa/games/crash
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options as ChromeOptions
    from selenium.webdriver.edge.options import Options as EdgeOptions
    from selenium.webdriver.chrome.service import Service as ChromeService
    from selenium.webdriver.edge.service import Service as EdgeService
except ImportError:
    sys.exit("selenium is not installed. Run:  pip install selenium")


# ---------------------------------------------------------------------------
# Injected into EVERY frame before page scripts run (CDP).
# Same-origin iframe → events are pushed to window.top.__crashEvents
# ---------------------------------------------------------------------------
HOOK_JS = r"""
(() => {
  try {
    const root = window.top;
    if (!root.__crashEvents) {
      root.__crashEvents = [];
      root.__crashHooked = true;
    }
    if (window.__crashLocalHook) return;
    window.__crashLocalHook = true;

    const SEP = "\x1e";
    const OrigWS = window.WebSocket;
    if (!OrigWS) return;

    const Wrapped = function (url, protocols) {
      const sock = protocols === undefined ? new OrigWS(url) : new OrigWS(url, protocols);
      const u = String(url);
      if (u.indexOf("sockets/crash") === -1) return sock;

      try {
        root.__crashEvents.push({ kind: "connect", url: u, t: Date.now() });
      } catch (e) {}

      let buf = "";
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
                let msg;
                try { msg = JSON.parse(raw); } catch (e) { continue; }
                root.__crashEvents.push({ kind: "msg", msg: msg, t: Date.now() });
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
  } catch (e) {}
})();
"""

# Backup: read Vuex state every poll (works even if WS hook misses a frame)
VUEX_JS = r"""
(() => {
  try {
    const f = document.querySelector('iframe[src*="games-frame"]');
    if (!f || !f.contentWindow) return null;
    const doc = f.contentWindow.document;
    const app = doc.querySelector("#app") || doc.body;
    if (!app || !app.__vue_app__) return null;
    const st = app.__vue_app__.config.globalProperties.$store.state.crash;
    if (!st) return null;
    return {
      stageId: st.stageId,
      nextStageId: st.nextStageId,
      stageStatusId: st.stageStatusId,
      betsAmount: st.betsAmount,
      countAllPlayers: st.countAllPlayers,
      totalGain: st.totalGain,
      gainCoef: st.gainCoef,
      isResultReceived: st.isResultReceived,
      historyLen: Array.isArray(st.history) ? st.history.length : null,
      t: Date.now(),
    };
  } catch (e) {
    return null;
  }
})();
"""


STATUS_NAMES = {
    0: "planned",
    1: "waiting",
    2: "accepting_bets",
    3: "started",
    4: "ended",
    5: "closed",
}

COLUMNS = [
    "stageId",
    "nextStageId",
    "status",
    "statusName",
    "t_waiting_ms",
    "t_betting_ms",
    "t_start_ms",
    "t_crash_ms",
    "t_end_ms",
    "betting_seconds",
    "betting_delay",
    "bets_amount",
    "players_count",
    "total_gain",
    "crash_coef",
    "start_ts",
    "events_count",
    "bets_events",
    "results_json",
    "players_sample_json",
    "cashouts_json",
    "vuex_last_status",
    "vuex_last_bets",
    "vuex_last_n",
]


class RoundAggregator:
    def __init__(self) -> None:
        self.rounds: dict[int, dict] = {}
        self.order: list[int] = []

    def _ensure(self, stage_id) -> dict | None:
        try:
            sid = int(stage_id)
        except (TypeError, ValueError):
            return None
        if sid not in self.rounds:
            self.rounds[sid] = {
                "stageId": sid,
                "nextStageId": None,
                "status": None,
                "statusName": "",
                "t_waiting_ms": None,
                "t_betting_ms": None,
                "t_start_ms": None,
                "t_crash_ms": None,
                "t_end_ms": None,
                "betting_seconds": None,
                "betting_delay": None,
                "bets_amount": None,
                "players_count": None,
                "total_gain": None,
                "crash_coef": None,
                "start_ts": None,
                "events_count": 0,
                "bets_events": 0,
                "results_json": [],
                "players_sample_json": None,
                "cashouts_json": [],
                "vuex_last_status": None,
                "vuex_last_bets": None,
                "vuex_last_n": None,
            }
            self.order.append(sid)
        return self.rounds[sid]

    def handle_event(self, target: str, args, now: int) -> None:
        a = args[0] if isinstance(args, list) and args else args
        if not isinstance(a, dict):
            return
        sid = a.get("l", a.get("stageId"))
        row = self._ensure(sid)
        if row is None:
            return
        row["events_count"] += 1

        if target == "OnStage":
            row["status"] = 1
            row["statusName"] = STATUS_NAMES[1]
            row["t_waiting_ms"] = now
            if a.get("ln") is not None:
                row["nextStageId"] = a["ln"]

        elif target == "OnBetting":
            row["status"] = 2
            row["statusName"] = STATUS_NAMES[2]
            row["t_betting_ms"] = now
            if a.get("a") is not None:
                row["betting_seconds"] = a["a"]
            if a.get("w") is not None:
                row["betting_delay"] = a["w"]
            if a.get("bid") is not None:
                row["bets_amount"] = a["bid"]
            if a.get("n") is not None:
                row["players_count"] = a["n"]
            if a.get("won") is not None:
                row["total_gain"] = a["won"]

        elif target == "OnStart":
            row["status"] = 3
            row["statusName"] = STATUS_NAMES[3]
            row["t_start_ms"] = now
            if a.get("ts") is not None:
                row["start_ts"] = a["ts"]
            if a.get("f"):
                row["crash_coef"] = a["f"]

        elif target == "OnBets":
            if a.get("bid") is not None:
                row["bets_amount"] = a["bid"]
            if a.get("n") is not None:
                row["players_count"] = a["n"]
            q = a.get("q")
            if isinstance(q, list) and q:
                sample = [
                    {
                        "i": p.get("i", p.get("userId")),
                        "b": p.get("b", p.get("betAmount")),
                        "k": p.get("k", p.get("coefficient")),
                        "w": p.get("w", p.get("winningAmount")),
                    }
                    for p in q[:40]
                    if isinstance(p, dict)
                ]
                row["players_sample_json"] = sample
            row["bets_events"] += 1

        elif target == "OnCashouts":
            if a.get("won") is not None:
                row["total_gain"] = a["won"]
            if a.get("n") is not None:
                row["players_count"] = a["n"]
            q = a.get("q")
            if isinstance(q, list):
                winners = []
                for p in q:
                    if not isinstance(p, dict):
                        continue
                    w = p.get("w", p.get("winningAmount")) or 0
                    if w:
                        winners.append(
                            {
                                "i": p.get("i", p.get("userId")),
                                "k": p.get("k", p.get("coefficient")),
                                "w": w,
                            }
                        )
                row["cashouts_json"] = winners[:50]

        elif target == "OnCrash":
            row["status"] = 4
            row["statusName"] = STATUS_NAMES[4]
            row["t_crash_ms"] = now
            row["t_end_ms"] = now
            if a.get("f") is not None:
                row["crash_coef"] = a["f"]

        elif target == "OnResult":
            row["results_json"].append(
                {"i": a.get("i"), "f": a.get("f"), "k": a.get("k"), "win": a.get("win"), "t": a.get("t")}
            )
            if row["crash_coef"] is None and a.get("f") is not None:
                row["crash_coef"] = a["f"]

        elif target == "OnRegistration":
            if a.get("l") is not None:
                cur = self._ensure(a["l"])
                if cur:
                    if a.get("s") is not None:
                        cur["status"] = a["s"]
                        cur["statusName"] = STATUS_NAMES.get(a["s"], str(a["s"]))
                    for src, dst in (("bid", "bets_amount"), ("n", "players_count"), ("won", "total_gain"), ("p", "crash_coef")):
                        if a.get(src) is not None:
                            cur[dst] = a[src]
                    if a.get("ln") is not None:
                        cur["nextStageId"] = a["ln"]
            h = a.get("h")
            if isinstance(h, list):
                for item in h:
                    if not isinstance(item, dict) or item.get("l") is None:
                        continue
                    hr = self._ensure(item["l"])
                    if not hr:
                        continue
                    if item.get("f") is not None:
                        hr["crash_coef"] = item["f"]
                    if item.get("t") is not None:
                        hr["start_ts"] = item["t"]
                    if not hr["statusName"]:
                        hr["statusName"] = "history"
                    hr["results_json"].append({"source": "registration_history", **item})

    def apply_vuex(self, snap: dict) -> None:
        sid = snap.get("stageId")
        row = self._ensure(sid)
        if row is None:
            return
        if snap.get("stageStatusId") is not None:
            row["vuex_last_status"] = snap["stageStatusId"]
            # only fill status if we have no WS status yet
            if row["status"] is None:
                row["status"] = snap["stageStatusId"]
                row["statusName"] = STATUS_NAMES.get(snap["stageStatusId"], str(snap["stageStatusId"]))
        if snap.get("betsAmount") is not None:
            row["vuex_last_bets"] = snap["betsAmount"]
            if row["bets_amount"] is None:
                row["bets_amount"] = snap["betsAmount"]
        if snap.get("countAllPlayers") is not None:
            row["vuex_last_n"] = snap["countAllPlayers"]
            if row["players_count"] is None:
                row["players_count"] = snap["countAllPlayers"]
        if snap.get("totalGain") is not None and row["total_gain"] is None:
            row["total_gain"] = snap["totalGain"]
        if snap.get("nextStageId") is not None and row["nextStageId"] is None:
            row["nextStageId"] = snap["nextStageId"]

    def rows(self) -> list[dict]:
        return [self.rounds[i] for i in self.order]

    def write_csv(self, path: Path) -> int:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8-sig") as f:
            w = csv.DictWriter(f, fieldnames=COLUMNS, extrasaction="ignore")
            w.writeheader()
            for row in self.rows():
                out = dict(row)
                out["results_json"] = json.dumps(out.get("results_json") or [], ensure_ascii=False)
                out["players_sample_json"] = json.dumps(out.get("players_sample_json") or [], ensure_ascii=False)
                out["cashouts_json"] = json.dumps(out.get("cashouts_json") or [], ensure_ascii=False)
                w.writerow(out)
        return len(self.order)


def build_driver(
    headless: bool,
    binary: str | None,
    driver_path: str | None,
    browser: str = "edge",
    profile_dir: str | None = None,
    debugger_address: str | None = None,
):
    """Build Selenium driver.

    debugger_address: attach to an already-running browser (uses YOUR profile,
                      cookies, VPN — site sees a normal session, not a bot).
    profile_dir: persistent user-data-dir so cookies survive between runs.
    """
    common = [
        "--no-first-run",
        "--no-default-browser-check",
        "--window-size=1400,900",
        "--lang=fa-IR",
        "--disable-gpu",
        "--mute-audio",
        # look less like Selenium
        "--disable-blink-features=AutomationControlled",
    ]
    if headless:
        common.append("--headless=new")

    if browser == "chrome":
        opts = ChromeOptions()
    else:
        opts = EdgeOptions()

    # attach mode: only debuggerAddress, no extra args that fight the live session
    if debugger_address:
        opts.add_experimental_option("debuggerAddress", debugger_address)
        if driver_path and browser == "edge":
            driver = webdriver.Edge(options=opts, service=EdgeService(executable_path=driver_path))
        elif driver_path and browser == "chrome":
            driver = webdriver.Chrome(options=opts, service=ChromeService(executable_path=driver_path))
        elif browser == "chrome":
            driver = webdriver.Chrome(options=opts)
        else:
            driver = webdriver.Edge(options=opts)
        driver.set_page_load_timeout(60)
        return driver

    for a in common:
        opts.add_argument(a)
    # strip webdriver flag
    opts.add_experimental_option("excludeSwitches", ["enable-automation", "enable-logging"])
    opts.add_experimental_option("useAutomationExtension", False)
    opts.add_argument("--disable-infobars")
    opts.add_argument(
        "--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/152.0.0.0 Safari/537.36 Edg/152.0.0.0"
    )
    if profile_dir:
        opts.add_argument(f"--user-data-dir={profile_dir}")
    if binary:
        opts.binary_location = binary

    if browser == "chrome":
        if driver_path:
            driver = webdriver.Chrome(options=opts, service=ChromeService(executable_path=driver_path))
        else:
            driver = webdriver.Chrome(options=opts)
    else:
        if driver_path:
            driver = webdriver.Edge(options=opts, service=EdgeService(executable_path=driver_path))
        else:
            driver = webdriver.Edge(options=opts)
    driver.set_page_load_timeout(60)
    return driver


def main() -> None:
    ap = argparse.ArgumentParser(description="Collect 1xBet Crash live round data to CSV")
    ap.add_argument("--url", default="https://ir.1xbet.com/fa/games/crash")
    ap.add_argument("--out", default="crash_rounds.csv")
    ap.add_argument("--minutes", type=float, default=5.0, help="how long to collect")
    ap.add_argument("--poll", type=float, default=1.0, help="poll interval seconds")
    ap.add_argument("--headless", action="store_true")
    ap.add_argument("--binary", default=None, help="Chrome/Edge binary path")
    ap.add_argument(
        "--driver",
        default=None,
        help="path to chromedriver / msedgedriver (default: auto or bundled Edge driver)",
    )
    ap.add_argument(
        "--browser",
        default="edge",
        choices=["edge", "chrome"],
        help="browser to use (default: edge)",
    )
    ap.add_argument("--min-rounds", type=int, default=0, help="stop early after N rounds with crash_coef")
    ap.add_argument(
        "--cdp",
        default=None,
        metavar="HOST:PORT",
        help="attach to a running browser, e.g. 127.0.0.1:9222 (uses YOUR session — site won't 404)",
    )
    ap.add_argument(
        "--profile",
        default=None,
        help="persistent Edge/Chrome user-data-dir (cookies survive between runs)",
    )
    ap.add_argument(
        "--serve",
        action="store_true",
        help="launch Edge with remote debugging on :9222 and keep it open (use this browser manually once if needed)",
    )
    args = ap.parse_args()

    # bundled Edge driver (downloaded next to this project)
    default_driver = Path(__file__).resolve().parent / "_drivers" / "msedgedriver.exe"
    if not args.driver and default_driver.exists():
        args.driver = str(default_driver)

    if args.serve and not args.cdp:
        # launch a visible Edge with CDP port, then attach to it
        args.cdp = "127.0.0.1:9222"
        if not args.profile:
            args.profile = str(Path(__file__).resolve().parent / "_profile")
        print(f"[serve] starting Edge with CDP on {args.cdp}, profile={args.profile}")
        print("[serve] if the page 404s, open it once in THIS window until it loads,")
        print("        then re-run this script with --cdp 127.0.0.1:9222")
        import subprocess

        edge = (
            args.binary
            or r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
        )
        subprocess.Popen(
            [
                edge,
                f"--remote-debugging-port=9222",
                f"--user-data-dir={args.profile}",
                "--no-first-run",
                "--no-default-browser-check",
                "--window-size=1400,900",
                args.url,
            ],
            shell=False,
        )
        time.sleep(4)

    out_path = Path(args.out)
    agg = RoundAggregator()
    deadline = time.time() + args.minutes * 60
    event_cursor = 0
    completed = 0

    print(f"opening: {args.url}")
    print(f"browser: {args.browser}  driver: {args.driver or 'auto'}  cdp: {args.cdp or '-'}")
    print(f"collect for {args.minutes} min → {out_path.resolve()}")

    driver = build_driver(
        args.headless,
        args.binary,
        args.driver,
        args.browser,
        profile_dir=args.profile,
        debugger_address=args.cdp,
    )
    try:
        # Install hook BEFORE any document script runs (all frames)
        driver.execute_cdp_cmd(
            "Page.addScriptToEvaluateOnNewDocument",
            {"source": HOOK_JS},
        )
        try:
            driver.execute_cdp_cmd("Network.enable", {})
        except Exception:
            pass

        # attach mode: page may already be open — go to URL so hook applies on load
        driver.get(args.url)

        # Wait up to 45s for the games-frame iframe (SPA + CDN can be slow)
        game_iframe_ready = False
        for attempt in range(15):
            time.sleep(3)
            try:
                title = driver.title
                frames = driver.execute_script(
                    "return Array.from(document.querySelectorAll('iframe')).map(f => f.src);"
                ) or []
                has_game = any("games-frame" in (s or "") for s in frames)
                print(f"[probe {attempt + 1}] title={title[:60]!r} iframes={frames}")
                if has_game:
                    game_iframe_ready = True
                    break
                # empty src iframe sometimes appears first — reload once mid-way
                if attempt == 4:
                    print("[retry] reloading page…")
                    driver.get(args.url)
            except Exception as e:
                print(f"[probe {attempt + 1}] error: {e}")
        if not game_iframe_ready:
            print("[warn] game iframe never appeared — page may be blocked/down; still polling…")
        print("collecting…")

        last_write = 0.0
        iframe_warned = False
        while time.time() < deadline:
            time.sleep(args.poll)

            # periodic page health check
            if not iframe_warned and time.time() > deadline - args.minutes * 60 + 20:
                try:
                    frames = driver.execute_script(
                        "return Array.from(document.querySelectorAll('iframe')).map(f => f.src);"
                    ) or []
                    if not any("games-frame" in (s or "") for s in frames):
                        print(f"[warn] still no game iframe after 20s. iframes={frames}")
                        iframe_warned = True
                except Exception:
                    pass

            # 1) drain WebSocket events
            try:
                events = driver.execute_script(
                    "return (window.__crashEvents || []).slice();"
                ) or []
            except Exception:
                events = []

            if len(events) > event_cursor:
                for ev in events[event_cursor:]:
                    if not isinstance(ev, dict):
                        continue
                    if ev.get("kind") == "connect":
                        print(f"  [ws] connect {ev.get('url', '')[:100]}")
                    elif ev.get("kind") == "msg":
                        msg = ev.get("msg") or {}
                        if msg.get("type") == 1 and msg.get("target"):
                            target = msg["target"]
                            args_ = msg.get("arguments")
                            agg.handle_event(target, args_, ev.get("t") or int(time.time() * 1000))
                            a0 = args_[0] if isinstance(args_, list) and args_ and isinstance(args_[0], dict) else {}
                            print(
                                f"  [evt] {target:16s} l={a0.get('l')} f={a0.get('f')} "
                                f"bid={a0.get('bid')} n={a0.get('n')}"
                            )
                event_cursor = len(events)

            # 2) Vuex snapshot backup
            try:
                snap = driver.execute_script(VUEX_JS)
                if snap:
                    agg.apply_vuex(snap)
            except Exception:
                pass

            # 3) periodic CSV
            now = time.time()
            if now - last_write >= 5.0:
                n = agg.write_csv(out_path)
                last_write = now
                done = sum(1 for r in agg.rows() if r.get("crash_coef"))
                print(f"  … csv rows={n} with_crash_coef={done}")

            # 4) early stop
            if args.min_rounds > 0:
                done = sum(1 for r in agg.rows() if r.get("crash_coef"))
                if done >= args.min_rounds:
                    print(f"reached {done} completed rounds, stopping")
                    break

            # page still alive?
            if not driver.current_url:
                print("browser closed unexpectedly")
                break

    except KeyboardInterrupt:
        print("\ninterrupted")
    finally:
        n = agg.write_csv(out_path)
        done = sum(1 for r in agg.rows() if r.get("crash_coef"))
        print(f"\ndone. wrote {out_path.resolve()}  rows={n} completed_rounds={done}")
        try:
            driver.quit()
        except Exception:
            pass


if __name__ == "__main__":
    main()
