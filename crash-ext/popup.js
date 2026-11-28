async function getActiveTab() {
  const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
  return tab;
}

async function callCollector(fn) {
  const tab = await getActiveTab();
  if (!tab || !tab.id || !/^https:\/\/ir\.1xbet\.com\//.test(tab.url || "")) {
    return { error: "Active tab is not ir.1xbet.com" };
  }
  const [res] = await chrome.scripting.executeScript({
    target: { tabId: tab.id, allFrames: false },
    func: (body) => {
      try {
        const api = window.crashCollector || (window.top && window.top.crashCollector);
        if (!api) return { error: "Collector not loaded yet — open the Crash game page" };
        if (body === "status") return { ok: true, data: api.status() };
        if (body === "csv") return { ok: true, data: api.toCSV() };
        if (body === "export") {
          const name = api.exportCSV();
          return { ok: true, data: name };
        }
        return { error: "unknown op" };
      } catch (e) {
        return { error: String(e) };
      }
    },
    args: [fn],
  });
  return res && res.result;
}

document.getElementById("export").addEventListener("click", async () => {
  const el = document.getElementById("status");
  el.textContent = "exporting…";
  const r = await callCollector("export");
  el.textContent = r && r.ok ? "saved: " + r.data : (r && r.error) || "failed";
});

// show status on open
(async () => {
  const el = document.getElementById("status");
  const r = await callCollector("status");
  if (r && r.ok) {
    const s = r.data;
    el.textContent =
      `rounds: ${s.rounds}\ncompleted: ${s.completed}\nevents: ${s.events}\n` +
      s.last.map((l) => `  ${l.stageId} ${l.status} coef=${l.coef ?? "—"}`).join("\n");
  } else {
    el.textContent = (r && r.error) || "no data";
  }
})();
