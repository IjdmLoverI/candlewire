"use strict";
(function () {
  const T = {
    en: {
      skip: "Skip to the chart", chartTitle: "Chart", market: "Market", interval: "Candle length",
      alertsTitle: "Price alerts", when: "Tell me when the price goes", above: "above", below: "below", price: "Price",
      sendTo: "Send to", outbox: "Outbox on this page", addAlert: "Add alert", outboxTitle: "Outbox",
      footer: "Read-only prices. No trading, no keys, no advice.",
      replayBanner: "Replay data: these prices are generated, not real. Nothing here is trading advice.",
      live: "Live", connecting: "Connecting…", reconnecting: "Reconnecting…", replay: "Replay data",
      noData: "No candles yet. Waiting for trades…", gapLine: "No data from {a} to {b} ({r}).",
      lagged: "This page fell behind and skipped {n} updates.",
      bad_price: "Enter a price above zero, for example 65000.5.", created: "Alert added.", removed: "Alert removed.",
      noAlerts: "No alerts yet.", noOutbox: "Nothing here yet. A fired alert shows up here.",
      remove: "Remove", fired: "fired", active: "waiting", webhook: "Webhook", telegram: "Telegram",
      webhookUrl: "Webhook address (https)", chatId: "Telegram chat id", error: "Something went wrong: {m}",
      goesAbove: "above", goesBelow: "below", last: "Last", candle: "Candle", close: "close", vol: "volume",
      feedDown: "Feed down since {a}", feedError: "Exchange error: {m}", stale: "No trades for {n} s", ago: "{n} s ago", incompleteNote: "{n} candles are incomplete (a late trade was lost), shown in amber.",
      refusedClock: "Trades are refused: check the host clock.", chartLoadFailed: "Could not load the history, trying again…",
    },
    uk: {
      skip: "Перейти до графіка", chartTitle: "Графік", market: "Ринок", interval: "Тривалість свічки",
      alertsTitle: "Цінові сповіщення", when: "Сповісти, коли ціна стане", above: "вищою за", below: "нижчою за", price: "Ціна",
      sendTo: "Куди надіслати", outbox: "Скринька на цій сторінці", addAlert: "Додати сповіщення", outboxTitle: "Скринька",
      footer: "Лише перегляд цін. Без торгівлі, ключів і порад.",
      replayBanner: "Дані повтору: ці ціни згенеровані, а не справжні. Це не фінансова порада.",
      live: "Наживо", connecting: "З’єднання…", reconnecting: "Перез’єднання…", replay: "Дані повтору",
      noData: "Свічок ще немає. Чекаємо на угоди…", gapLine: "Немає даних з {a} до {b} ({r}).",
      lagged: "Сторінка відстала й пропустила оновлень: {n}.",
      bad_price: "Введіть ціну більше нуля, наприклад 65000.5.", created: "Сповіщення додано.", removed: "Сповіщення видалено.",
      noAlerts: "Сповіщень ще немає.", noOutbox: "Тут поки порожньо. Спрацювавше сповіщення з’явиться тут.",
      remove: "Видалити", fired: "спрацювало", active: "чекає", webhook: "Вебхук", telegram: "Telegram",
      webhookUrl: "Адреса вебхука (https)", chatId: "Ідентифікатор чату Telegram", error: "Щось пішло не так: {m}",
      goesAbove: "вище", goesBelow: "нижче", last: "Остання", candle: "Свічка", close: "закриття", vol: "обсяг",
      feedDown: "Канал біржі не працює з {a}", feedError: "Помилка біржі: {m}", stale: "Немає угод {n} с", ago: "{n} с тому", incompleteNote: "Неповних свічок: {n} (пізню угоду втрачено), позначені бурштиновим.",
      refusedClock: "Угоди відхиляються: перевірте годинник сервера.", chartLoadFailed: "Не вдалося завантажити історію, пробуємо ще…",
    },
  };
  const $ = (id) => document.getElementById(id);
  let lang = localStorage.getItem("cw_lang") || ((navigator.language || "en").startsWith("uk") ? "uk" : "en");
  const t = (k, v) => (T[lang][k] || T.en[k] || k).replace(/\{(\w+)\}/g, (_, n) => (v && v[n] !== undefined ? v[n] : ""));
  let clientId = localStorage.getItem("cw_client");
  if (!clientId) {
    clientId = (crypto.randomUUID ? crypto.randomUUID() : String(Date.now()) + Math.random().toString(16).slice(2)).replace(/[^A-Za-z0-9-]/g, "");
    localStorage.setItem("cw_client", clientId);
  }

  let config = { alerts: { outbox: true } };
  let symbols = [];
  let current = null; // {exchange, symbol}
  let interval = "1s";
  let chart, series, ws, wsTimer, wsAttempt = 0, state = "connecting";
  const lastClose = {};

  function applyLang() {
    document.documentElement.lang = lang;
    document.querySelectorAll("[data-i18n]").forEach((el) => { el.textContent = t(el.dataset.i18n); });
    $("lang").textContent = lang === "en" ? "UK" : "EN";
    $("lang").setAttribute("aria-label", lang === "en" ? "Українська" : "English");
    $("a-price").setAttribute("aria-label", t("price"));
    setStatus(state);
    renderTargetExtra();
    loadAlerts();
    loadOutbox();
  }

  // What the server says about the exchange feed (a "status" message every two seconds).
  let feed = null;
  let feedAt = 0;

  function ageSeconds() {
    if (!feed || feed.last_trade_ms == null) return null;
    return Math.max(0, Math.round((feed.now_ms - feed.last_trade_ms + (Date.now() - feedAt)) / 1000));
  }

  /** "Live" means: our socket is open AND the exchange feed is connected AND trades are arriving. */
  function setStatus(s) {
    state = s;
    const el = $("status");
    const replayNow = current && current.source === "replay";
    let text;
    let good = false;
    if (s !== "live") {
      text = t(s === "reconnecting" ? "reconnecting" : "connecting");
    } else if (!feed) {
      text = t("connecting");
    } else if (feed.error) {
      text = t("feedError", { m: feed.error });
    } else if (!feed.connected) {
      text = t("feedDown", { a: fmtTime(feed.last_change_ms) });
    } else if (feed.refused_since_used >= 20) {
      text = t("refusedClock");
    } else if ((ageSeconds() ?? 0) > 30) {
      text = t("stale", { n: ageSeconds() });
    } else {
      text = replayNow ? t("replay") : t("live");
      good = true;
    }
    el.className = "badge " + (good ? "ok" : "bad");
    el.textContent = text;
  }

  async function api(path, opts) {
    const r = await fetch(path, Object.assign({ headers: { "x-client-id": clientId, "content-type": "application/json" } }, opts));
    if (r.status === 204) return null;
    const body = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(body.error || String(r.status));
    return body;
  }

  const toBar = (c) => ({ time: Math.floor(c.open_ms / 1000), open: +c.open, high: +c.high, low: +c.low, close: +c.close });
  const fmtTime = (ms) => new Date(ms).toLocaleTimeString(lang === "uk" ? "uk-UA" : "en-GB", { hour12: false });

  function initChart() {
    const LW = window.LightweightCharts;
    chart = LW.createChart($("chart"), {
      autoSize: true,
      layout: { background: { color: "#171e26" }, textColor: "#c9d4df" },
      grid: { vertLines: { color: "#232d38" }, horzLines: { color: "#232d38" } },
      timeScale: { timeVisible: true, secondsVisible: true, borderColor: "#2a3540" },
      rightPriceScale: { borderColor: "#2a3540" },
    });
    series = chart.addSeries(LW.CandlestickSeries, { upColor: "#3fb68b", downColor: "#f0616d", wickUpColor: "#3fb68b", wickDownColor: "#f0616d", borderVisible: false });
  }

  let selSeq = 0; // changes with every selection, so answers for an older one are ignored
  let lastBarTime = 0;
  let sinceOpen = []; // live bars that arrived while the history was loading

  function barOf(c) {
    const bar = toBar(c);
    if (c.incomplete) Object.assign(bar, { color: "#f2cc60", borderColor: "#f2cc60", wickColor: "#f2cc60" });
    return bar;
  }

  function applyBar(bar) {
    if (bar.time < lastBarTime) return; // an older second: the chart cannot take it, and it is not news
    try {
      series.update(bar);
      lastBarTime = bar.time;
    } catch (e) {
      /* the chart refused an out-of-order bar; ignore it */
    }
  }

  async function loadHistory(seq) {
    if (!current || seq !== selSeq) return;
    const q = new URLSearchParams({ exchange: current.exchange, symbol: current.symbol, interval, limit: "300" });
    let page;
    try {
      page = await api("/api/candles?" + q);
    } catch (e) {
      if (seq !== selSeq) return;
      $("note").textContent = t("chartLoadFailed");
      setTimeout(() => loadHistory(seq), 3000);
      return;
    }
    if (seq !== selSeq) return;
    $("note").textContent = "";
    series.setData(page.candles.map(barOf));
    lastBarTime = page.candles.length ? Math.floor(page.candles[page.candles.length - 1].open_ms / 1000) : 0;
    for (const bar of sinceOpen) applyBar(bar);
    sinceOpen = [];
    chart.timeScale().fitContent();
    const gaps = page.gaps.slice(-3).map((g) => t("gapLine", { a: fmtTime(g.from_ms), b: fmtTime(g.to_ms), r: g.reason }));
    const incomplete = page.candles.filter((c) => c.incomplete).length;
    const lines = [];
    if (page.candles.length === 0) lines.push(t("noData"));
    lines.push(...gaps);
    if (incomplete) lines.push(t("incompleteNote", { n: incomplete }));
    $("gaps").textContent = lines.join(" ");
    const last = page.candles[page.candles.length - 1];
    if (last) showLast(last);
  }

  function showLast(c) {
    lastClose[current.symbol] = c.close;
    const age = ageSeconds();
    $("last").textContent = `${t("last")} ${c.close} · ${t("vol")} ${c.volume}` + (age !== null ? ` · ${t("ago", { n: age })}` : "");
  }

  function closeWs() {
    clearTimeout(wsTimer);
    if (ws) {
      ws.onclose = null;
      ws.onmessage = null;
      ws.close();
      ws = null;
    }
  }

  function connectWs(seq) {
    closeWs();
    if (!current || seq !== selSeq) return;
    setStatus(wsAttempt === 0 ? "connecting" : "reconnecting");
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const q = new URLSearchParams({ exchange: current.exchange, symbol: current.symbol, interval });
    const socket = new WebSocket(`${proto}//${location.host}/ws?${q}`);
    ws = socket;
    socket.onopen = () => {
      wsAttempt = 0;
      feed = null;
      setStatus("live");
      sinceOpen = [];
      loadHistory(seq); // every (re)connect: whatever closed meanwhile is fetched again
    };
    socket.onmessage = (e) => {
      if (seq !== selSeq) return;
      const m = JSON.parse(e.data);
      if (m.type === "status") {
        feed = m;
        feedAt = Date.now();
        setStatus(state);
        return;
      }
      if (m.type === "lagged") {
        $("note").textContent = t("lagged", { n: m.skipped });
        loadHistory(seq);
        return;
      }
      if (m.closed) return; // the same candle again, final; the open version was already drawn
      const bar = barOf(m);
      sinceOpen.push(bar);
      applyBar(bar);
      showLast(m);
    };
    socket.onclose = () => {
      if (seq !== selSeq) return;
      setStatus("reconnecting");
      wsAttempt += 1;
      wsTimer = setTimeout(() => connectWs(seq), Math.min(10000, 500 * 2 ** wsAttempt) * (0.5 + Math.random() / 2));
    };
  }

  function select() {
    const [exchange, symbol] = $("symbol").value.split("|");
    selSeq += 1;
    closeWs(); // the old socket goes first, so it cannot draw another market on this chart
    current = symbols.find((s) => s.exchange === exchange && s.symbol === symbol) || null;
    wsAttempt = 0;
    feed = null;
    lastBarTime = 0;
    sinceOpen = [];
    series.setData([]);
    $("last").textContent = "";
    $("gaps").textContent = "";
    connectWs(selSeq); // the history is loaded when the socket opens
  }

  function renderTargetExtra() {
    const kind = $("a-target").value;
    $("a-extra-wrap").hidden = kind === "outbox";
    $("a-extra-label").textContent = kind === "webhook" ? t("webhookUrl") : t("chatId");
  }

  function setupTargets() {
    const sel = $("a-target");
    const a = config.alerts;
    sel.querySelectorAll("option:not([value=outbox])").forEach((o) => o.remove());
    if (a.webhook) sel.add(new Option(t("webhook"), "webhook"));
    if (a.telegram) sel.add(new Option(t("telegram"), "telegram"));
    $("a-target-wrap").hidden = sel.options.length < 2;
  }

  function li(text, extra) {
    const el = document.createElement("li");
    const span = document.createElement("span");
    span.textContent = text;
    el.append(span);
    if (extra) el.append(extra);
    return el;
  }

  async function loadAlerts() {
    const list = await api("/api/alerts").catch(() => []);
    const ul = $("alerts");
    ul.replaceChildren();
    if (list.length === 0) ul.append(li(t("noAlerts")));
    for (const a of list) {
      const btn = document.createElement("button");
      btn.type = "button"; btn.className = "small"; btn.textContent = t("remove");
      btn.setAttribute("aria-label", `${t("remove")}: ${a.symbol} ${a.direction === "above" ? t("goesAbove") : t("goesBelow")} ${a.price}`);
      btn.onclick = async () => { await api("/api/alerts/" + a.id, { method: "DELETE" }).catch(() => {}); $("a-msg").textContent = t("removed"); loadAlerts(); };
      ul.append(li(`${a.symbol} ${a.direction === "above" ? t("goesAbove") : t("goesBelow")} ${a.price} · ${a.fired_ms ? t("fired") : t("active")}`, btn));
    }
  }

  async function loadOutbox() {
    const list = await api("/api/outbox").catch(() => []);
    const ul = $("outbox");
    ul.replaceChildren();
    if (list.length === 0) ul.append(li(t("noOutbox")));
    for (const o of list) {
      const when = document.createElement("span");
      when.className = "when"; when.textContent = new Date(o.created_ms).toLocaleString(lang === "uk" ? "uk-UA" : "en-GB", { hour12: false });
      ul.append(li(o.text, when));
    }
  }

  $("alert-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const price = $("a-price").value.trim().replace(",", ".");
    if (!/^\d+(\.\d+)?$/.test(price) || +price <= 0) { $("a-msg").textContent = t("bad_price"); $("a-price").focus(); return; }
    const kind = $("a-target").value;
    const target = kind === "webhook" ? { kind, url: $("a-extra").value.trim() } : kind === "telegram" ? { kind, chat_id: $("a-extra").value.trim() } : { kind: "outbox" };
    try {
      await api("/api/alerts", { method: "POST", body: JSON.stringify({ exchange: current.exchange, symbol: current.symbol, direction: $("a-direction").value, price, target }) });
      $("a-msg").textContent = t("created");
      $("a-price").value = "";
      loadAlerts();
    } catch (err) {
      $("a-msg").textContent = t("error", { m: err.message });
    }
  });
  $("a-target").addEventListener("change", renderTargetExtra);
  $("symbol").addEventListener("change", select);
  document.querySelectorAll("input[name=interval]").forEach((r) => r.addEventListener("change", () => { if (r.checked) { interval = r.value; select(); } }));
  $("lang").addEventListener("click", () => { lang = lang === "en" ? "uk" : "en"; localStorage.setItem("cw_lang", lang); applyLang(); });

  async function boot() {
    initChart();
    config = await api("/api/config");
    symbols = await api("/api/symbols");
    $("replay-banner").hidden = !config.replay;
    for (const s of symbols) {
      const o = new Option(s.source === "replay" ? `${s.symbol} · ${t("replay").toLowerCase()}` : `${s.symbol} · ${s.exchange}`, `${s.exchange}|${s.symbol}`);
      $("symbol").add(o);
    }
    setupTargets();
    applyLang();
    select();
    setInterval(() => { loadOutbox(); loadAlerts(); }, 5000);
  }
  boot().catch((e) => { $("gaps").textContent = t("error", { m: e.message }); });
})();
