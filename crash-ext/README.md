# Crash Round Collector — browser extension

Collects live round data from the 1xBet Crash game (SignalR WebSocket) and
**auto-writes CSV to a folder you choose**.

## Install (Edge or Chrome)

1. Open `edge://extensions` (or `chrome://extensions`)
2. Turn on **Developer mode**
3. Click **Load unpacked**
4. Select the `crash-ext` folder

## First use

1. Open `https://ir.1xbet.com/fa/games/crash`
2. Panel appears bottom-right → click **Choose folder…**
3. Pick any folder (e.g. `D:\Project\crash\data`)
4. Permission is remembered for next times

## Behavior

| rule | detail |
|---|---|
| New file per start | Each page load creates `crash_YYYY-MM-DD_HH-mm-ss.csv` in the chosen folder |
| Auto-update | File is rewritten after **every completed round** |
| Skip first round | The in-progress round at startup is ignored (would be incomplete) |
| Complete rows only | A row is written only when `crash_coef` is known (round finished) |
| New file now | Button switches to **New file now** while session is active |

## CSV columns

| column | meaning |
|---|---|
| stageId | round number |
| bets_amount | total money in round |
| players_count | player count |
| total_gain | total cashed out |
| crash_coef | final multiplier |

## Console API

```js
crashCollector.status()
crashCollector.toCSV()
crashCollector.exportCSV()
```
