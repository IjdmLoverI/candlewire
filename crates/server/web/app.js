"use strict";
(function () {
  // ---------------------------------------------------------------- texts
  const T = {
    en: {
      skip: "Skip to the chart", chartTitle: "Chart", chartLabel: "Candlestick chart", market: "Market", interval: "Candle length",
      tz: "All times on this page are UTC.", alertsTitle: "Price alerts", when: "Tell me when the price goes",
      above: "above", below: "below", price: "Price", sendTo: "Send to", outbox: "Outbox on this page",
      addAlert: "Add alert", outboxTitle: "Outbox", footerNote: "Read-only prices. No trading, no keys, no advice.",
      footerCharts: "Charts:", footerLicence: "Licence",
      replayBanner: "Replay data: these prices are generated, not real. Nothing here is trading advice.",
      replayName: "replay data",
      // state of the page (one place decides, see liveState)
      s_connecting: "Connecting…", s_reconnecting: "Reconnecting…", s_silent: "No news from the server", s_live: "Live",
      s_replay: "Replay data", s_waiting: "Waiting for the exchange", s_quiet: "No trades yet", s_stale: "No trades for",
      s_down: "Exchange feed down since", s_error: "Exchange error:", s_stuck: "Trades are refused: check the server clock",
      secondsShort: "s", agoSuffix: "ago",
      last: "Last", vol: "volume",
      noData: "No candles yet. Waiting for trades…", gapLine: "No data from {a} to {b} ({r}).",
      lagged: "This page fell behind and skipped {n} updates; the chart was refreshed.",
      incompleteNote: "Incomplete candles: {n} (a late trade is missing), shown in amber.",
      chartLoadFailed: "Could not load the history, trying again…",
      bad_price: "Enter a price above zero, for example 65000.5.",
      price_thousands: "Write the price without a thousands separator, for example 70000.",
      price_long: "That number is too long.",
      created: "Alert added: {symbol} {dir} {price}.", removed: "Alert removed.",
      removeFailed: "Could not remove the alert: {m}", error: "Something went wrong: {m}",
      listFailed: "Could not refresh. Showing what was loaded before.", listLoadFailed: "Could not load.",
      noAlerts: "No alerts yet.", noOutbox: "Nothing here yet. A fired alert shows up here.",
      remove: "Remove", fired: "fired", active: "waiting", webhook: "Webhook", telegram: "Telegram",
      webhookUrl: "Webhook address (https)", chatId: "Telegram chat id",
      outboxLine: "{market} is {dir} {threshold} (now {price})", delivered_telegram_sent: "sent to Telegram",
      delivered_telegram_failed: "Telegram failed", delivered_webhook_sent: "sent to the webhook", delivered_webhook_failed: "webhook failed",
      gap_disconnected: "connection lost", gap_restart: "service restarted", gap_crash: "service restarted after a crash",
      gap_joined: "feed joined mid-candle", gap_missed: "{n} trades missed", gap_late: "a late trade was lost",
      gap_dropped: "candles dropped, the database was away", err_default: "request failed ({s})",
    },
    uk: {
      skip: "Перейти до графіка", chartTitle: "Графік", chartLabel: "Свічковий графік", market: "Ринок", interval: "Тривалість свічки",
      tz: "Увесь час на цій сторінці вказано за UTC.", alertsTitle: "Цінові сповіщення", when: "Сповістити, коли ціна стане",
      above: "вищою за", below: "нижчою за", price: "Ціна", sendTo: "Куди надіслати", outbox: "Скринька на цій сторінці",
      addAlert: "Додати сповіщення", outboxTitle: "Скринька", footerNote: "Лише перегляд цін. Без торгівлі, ключів і порад.",
      footerCharts: "Графіки:", footerLicence: "Ліцензія",
      replayBanner: "Демо: ці ціни згенеровані, а не справжні. Це не фінансова порада.",
      replayName: "згенеровані дані",
      s_connecting: "З’єднання…", s_reconnecting: "З’єднуємося знову…", s_silent: "Сервер мовчить", s_live: "Наживо",
      s_replay: "Згенеровані дані", s_waiting: "Чекаємо на біржу", s_quiet: "Угод ще не було", s_stale: "Немає угод",
      s_down: "Канал біржі не працює з", s_error: "Помилка біржі:", s_stuck: "Угоди відхиляються: перевірте годинник сервера",
      secondsShort: "с", agoSuffix: "тому",
      last: "Остання", vol: "обсяг",
      noData: "Свічок ще немає. Чекаємо на угоди…", gapLine: "Немає даних з {a} до {b} ({r}).",
      lagged: "Сторінка відстала й пропустила оновлень: {n}. Графік оновлено.",
      incompleteNote: "Неповних свічок: {n} (бракує пізньої угоди), позначені бурштиновим.",
      chartLoadFailed: "Не вдалося завантажити історію, пробуємо ще…",
      bad_price: "Введіть ціну більше нуля, наприклад 65000.5.",
      price_thousands: "Напишіть ціну без роздільника тисяч, наприклад 70000.",
      price_long: "Це число задовге.",
      created: "Сповіщення додано: {symbol} {dir} {price}.", removed: "Сповіщення видалено.",
      removeFailed: "Не вдалося видалити сповіщення: {m}", error: "Щось пішло не так: {m}",
      listFailed: "Не вдалося оновити. Показано те, що було завантажено раніше.", listLoadFailed: "Не вдалося завантажити.",
      noAlerts: "Сповіщень ще немає.", noOutbox: "Тут поки порожньо. Сповіщення, що спрацювало, з’явиться тут.",
      remove: "Видалити", fired: "спрацювало", active: "чекає", webhook: "Вебхук", telegram: "Telegram",
      webhookUrl: "Адреса вебхука (https)", chatId: "Ідентифікатор чату Telegram",
      outboxLine: "{market}: ціна {dir} {threshold} (зараз {price})", delivered_telegram_sent: "надіслано в Telegram",
      delivered_telegram_failed: "Telegram не прийняв", delivered_webhook_sent: "надіслано на вебхук", delivered_webhook_failed: "вебхук не прийняв",
      gap_disconnected: "зв’язок втрачено", gap_restart: "сервіс перезапущено", gap_crash: "сервіс перезапущено після збою",
      gap_joined: "канал підключився посеред свічки", gap_missed: "пропущено угод: {n}", gap_late: "втрачено пізню угоду",
      gap_dropped: "свічки скинуто, база даних була недоступна", err_default: "запит не вдався ({s})",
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

  // ---------------------------------------------------------------- small pure helpers
  /** Times are shown in UTC everywhere on the page, the same as the chart axis. */
  const fmt = {
    time: (ms) => new Date(ms).toLocaleTimeString("en-GB", { hour12: false, timeZone: "UTC" }),
    dateTime: (ms) => new Date(ms).toLocaleString("en-GB", { hour12: false, timeZone: "UTC" }) + " UTC",
  };
  /** Digits after the decimal point in a price written as a string ("0.08123" -> 5). */
  function decimalsOf(text) {
    const m = /\.(\d+)$/.exec(String(text));
    return m ? m[1].length : 0;
  }
  /** What the visitor typed as a price: {ok, value} or {ok: false, reason: key of a text}. */
  function parsePrice(raw) {
    const text = String(raw).trim();
    if (!/^[\d.,]+$/.test(text)) return { ok: false, reason: "bad_price" };
    if (/^\d{1,3}(,\d{3})+(\.\d+)?$/.test(text) && !/^0,/.test(text)) return { ok: false, reason: "price_thousands" };
    const value = /^\d+,\d+$/.test(text) ? text.replace(",", ".") : text;
    if (!/^\d+(\.\d+)?$/.test(value) || !(Number(value) > 0)) return { ok: false, reason: "bad_price" };
    if (value.replace(".", "").length > 24) return { ok: false, reason: "price_long" };
    return { ok: true, value };
  }
  // Read-only view of the page's insides for the browser tests.
  window.__cw = { decimalsOf, parsePrice, buffered: () => sinceOpen.length, priceFormat: () => series.options().priceFormat, bars: () => series.data(), xOf: (time) => chart.timeScale().timeToCoordinate(time) };

  // ---------------------------------------------------------------- state
  let config = { alerts: { outbox: true } };
  let symbols = [];
  let current = null; // {exchange, symbol, source}
  let interval = "1s";
  let chart, series, ws, wsTimer;
  let wsOpen = false, wsAttempt = 0, lastMsgAt = 0;
  let selSeq = 0; // changes with every selection or reconnect, so late answers of an older one are ignored
  let histSeq = 0; // every history request has its own number; only the newest answer counts
  let loading = false;
  let sinceOpen = []; // live bars that arrive while a history request is out; empty otherwise
  let lastBarTime = 0;
  const barTimes = new Set();
  const incompleteTimes = new Set();
  let precision = 2;
  let feed = null; // last status message of the server for this market
  let feedAt = 0;
  let lastCandle = null; // the candle shown in #last
  let noteUntil = 0;
  let noteKey = null;
  let fitNext = false; // show the whole history once, with the first answer after a selection
  let reloadTimer = null;

  // ---------------------------------------------------------------- the one place that decides the state
  const serverNow = () => (feed ? feed.now_ms + (Date.now() - feedAt) : Date.now());
  const ageOf = (ms) => (ms == null ? null : Math.max(0, Math.round((serverNow() - ms) / 1000)));

  /** Live, stale or broken: everything the badge and the age text say comes from here. */
  function liveState() {
    if (!wsOpen) return { kind: wsAttempt === 0 ? "connecting" : "reconnecting" };
    if (Date.now() - lastMsgAt > 6000) return { kind: "silent" };
    if (!feed) return { kind: "connecting" };
    if (feed.error) return { kind: "error", text: feed.error };
    if (!feed.connected) return feed.last_change_ms ? { kind: "down", since: feed.last_change_ms } : { kind: "connecting" };
    if (feed.stuck) return { kind: "stuck" };
    if (!feed.subscribed) return { kind: "waiting" };
    const age = ageOf(feed.last_trade_ms);
    if (age === null) return { kind: "quiet" };
    if (age > 30) return { kind: "stale", age };
    return { kind: current && current.source === "replay" ? "replay" : "live" };
  }

  function renderState() {
    const s = liveState();
    const label =
      s.kind === "down" ? `${t("s_down")} ${fmt.time(s.since)} UTC`
      : s.kind === "error" ? `${t("s_error")} ${s.text}`
      : s.kind === "stale" ? t("s_stale")
      : t(`s_${s.kind}`);
    const badge = $("status");
    const text = $("status-text");
    if (text.textContent !== label) text.textContent = label; // a live region is read when its text changes
    $("status-age").textContent = s.kind === "stale" ? ` ${s.age} ${t("secondsShort")}` : "";
    const good = s.kind === "live" || s.kind === "replay";
    const cls = "badge " + (good ? "ok" : "bad");
    if (badge.className !== cls) badge.className = cls;
    renderLast();
  }

  function renderLast() {
    const el = $("last");
    if (!lastCandle) {
      el.textContent = "";
      return;
    }
    const age = ageOf(lastCandle.last_ts_ms);
    el.textContent = `${t("last")} ${lastCandle.close} · ${t("vol")} ${lastCandle.volume}` + (age !== null ? ` · ${age} ${t("secondsShort")} ${t("agoSuffix")}` : "");
  }

  // ---------------------------------------------------------------- language
  function marketLabel(s) {
    return s.source === "replay" ? `${s.symbol} · ${t("replayName")}` : `${s.symbol} · ${s.exchange}`;
  }

  function applyLang() {
    document.documentElement.lang = lang;
    document.querySelectorAll("[data-i18n]").forEach((el) => { el.textContent = t(el.dataset.i18n); });
    document.querySelectorAll("[data-i18n-label]").forEach((el) => { el.setAttribute("aria-label", t(el.dataset.i18nLabel)); });
    $("lang").textContent = lang === "en" ? "UK" : "EN";
    $("lang").setAttribute("aria-label", lang === "en" ? "UK, Українська" : "EN, English");
    $("a-price").setAttribute("aria-label", t("price"));
    // The texts of existing options change; the options and the selection stay.
    Array.from($("symbol").options).forEach((o, i) => { if (symbols[i]) o.textContent = marketLabel(symbols[i]); });
    const targets = { webhook: "webhook", telegram: "telegram" };
    Array.from($("a-target").options).forEach((o) => { o.textContent = o.value === "outbox" ? t("outbox") : t(targets[o.value]); });
    if (chart) chart.applyOptions({ localization: { locale: lang === "uk" ? "uk-UA" : "en-GB" } });
    renderTargetExtra();
    if (msgNow) setMsg(msgNow.key, msgNow.params);
    renderState();
    renderGaps();
    renderAlerts();
    renderOutbox();
  }

  // ---------------------------------------------------------------- network
  async function api(path, opts) {
    const r = await fetch(path, Object.assign({ headers: { "x-client-id": clientId, "content-type": "application/json" } }, opts));
    if (r.status === 204) return null;
    const body = await r.json().catch(() => ({}));
    if (!r.ok) {
      const e = new Error(body.error || t("err_default", { s: r.status }));
      e.status = r.status;
      throw e;
    }
    return body;
  }

  // ---------------------------------------------------------------- chart
  function initChart() {
    const LW = window.LightweightCharts;
    chart = LW.createChart($("chart"), {
      autoSize: true,
      layout: { background: { color: "#171e26" }, textColor: "#c9d4df" },
      grid: { vertLines: { color: "#232d38" }, horzLines: { color: "#232d38" } },
      timeScale: { timeVisible: true, secondsVisible: true, borderColor: "#2a3540" },
      rightPriceScale: { borderColor: "#2a3540" },
      localization: { locale: lang === "uk" ? "uk-UA" : "en-GB" },
    });
    series = chart.addSeries(LW.CandlestickSeries, { upColor: "#3fb68b", downColor: "#f0616d", wickUpColor: "#3fb68b", wickDownColor: "#f0616d", borderVisible: false });
  }

  const toBar = (c) => ({ time: Math.floor(c.open_ms / 1000), open: +c.open, high: +c.high, low: +c.low, close: +c.close });

  function barOf(c) {
    const bar = toBar(c);
    if (c.incomplete) incompleteTimes.add(bar.time);
    if (incompleteTimes.has(bar.time)) Object.assign(bar, { color: "#f2cc60", borderColor: "#f2cc60", wickColor: "#f2cc60" });
    return bar;
  }

  /** Cheap prices (0.08123) need more decimals than the library's default of two. */
  function growPrecision(c) {
    const p = Math.max(decimalsOf(c.open), decimalsOf(c.high), decimalsOf(c.low), decimalsOf(c.close));
    if (p > precision) {
      precision = p;
      series.applyOptions({ priceFormat: { type: "price", precision, minMove: Math.pow(10, -precision) } });
    }
  }

  function applyBar(bar) {
    if (bar.time >= lastBarTime) {
      try {
        series.update(bar);
        lastBarTime = bar.time;
        barTimes.add(bar.time);
      } catch (e) { /* the chart refused the bar; the next history load puts it right */ }
    } else if (barTimes.has(bar.time)) {
      try { series.update(bar, true); } catch (e) { /* same */ }
    }
  }

  /** Whitespace points for the time inside gaps, so the chart shows a hole where no data was. */
  function whitespace(candles, gaps) {
    const step = interval === "1m" ? 60 : 1;
    const have = new Set(candles.map((c) => Math.floor(c.open_ms / 1000)));
    const out = [];
    for (const g of gaps) {
      let n = 0;
      for (let ts = Math.ceil(g.from_ms / 1000 / step) * step; ts < g.to_ms / 1000 && n < 60; ts += step, n += 1) {
        if (!have.has(ts)) out.push({ time: ts });
      }
    }
    return out;
  }

  let lastGaps = [];
  let lastIncomplete = 0;
  let lastCandleCount = 0;

  function gapReason(reason) {
    const table = { disconnected: "gap_disconnected", restart: "gap_restart", "restart after a crash": "gap_crash", "feed joined mid-candle": "gap_joined", "a late trade was lost": "gap_late" };
    const m = /^(\d+) trades missed$/.exec(reason);
    if (m) return t("gap_missed", { n: m[1] });
    if (reason.startsWith("candles dropped")) return t("gap_dropped");
    return table[reason] ? t(table[reason]) : reason;
  }

  function renderGaps() {
    const lines = [];
    if (lastCandleCount === 0) lines.push(t("noData"));
    for (const g of lastGaps.slice(-3)) lines.push(t("gapLine", { a: fmt.time(g.from_ms), b: fmt.time(g.to_ms), r: gapReason(g.reason) }));
    if (lastIncomplete) lines.push(t("incompleteNote", { n: lastIncomplete }));
    $("gaps").textContent = lines.join(" ");
    const note = $("note");
    const text = Date.now() < noteUntil ? note.dataset.text || "" : "";
    if (note.textContent !== text) note.textContent = text;
  }

  function setNote(key, params, seconds) {
    const note = $("note");
    note.dataset.text = key ? t(key, params) : "";
    noteKey = key;
    noteUntil = key ? Date.now() + seconds * 1000 : 0;
    note.textContent = key ? note.dataset.text : "";
  }

  async function loadHistory() {
    if (!current) return;
    const seq = ++histSeq;
    const sel = selSeq;
    loading = true;
    sinceOpen = [];
    const q = new URLSearchParams({ exchange: current.exchange, symbol: current.symbol, interval, limit: "300" });
    let page;
    try {
      page = await api("/api/candles?" + q);
    } catch (e) {
      if (seq !== histSeq || sel !== selSeq) return;
      loading = false;
      setNote("chartLoadFailed", {}, 4);
      clearTimeout(reloadTimer);
      reloadTimer = setTimeout(loadHistory, 3000);
      return;
    }
    if (seq !== histSeq || sel !== selSeq) return; // an older answer
    if (noteKey === "chartLoadFailed") setNote(null); // the "fell behind" note stays for its own time
    barTimes.clear();
    incompleteTimes.clear();
    for (const c of page.candles) {
      if (c.incomplete) incompleteTimes.add(Math.floor(c.open_ms / 1000));
      growPrecision(c);
    }
    const bars = page.candles.map(barOf).concat(whitespace(page.candles, page.gaps)).sort((a, b) => a.time - b.time);
    series.setData(bars);
    page.candles.forEach((c) => barTimes.add(Math.floor(c.open_ms / 1000)));
    lastBarTime = page.candles.length ? Math.floor(page.candles[page.candles.length - 1].open_ms / 1000) : 0;
    loading = false;
    const buffered = sinceOpen;
    sinceOpen = [];
    for (const bar of buffered) applyBar(bar);
    if (fitNext) chart.timeScale().fitContent();
    fitNext = false;
    lastGaps = page.gaps;
    lastIncomplete = page.candles.filter((c) => c.incomplete).length;
    lastCandleCount = page.candles.length;
    const last = page.candles[page.candles.length - 1];
    if (last && (!lastCandle || last.last_ts_ms >= lastCandle.last_ts_ms)) lastCandle = last;
    renderGaps();
    renderState();
  }

  function closeWs() {
    clearTimeout(wsTimer);
    if (ws) {
      ws.onclose = null;
      ws.onmessage = null;
      ws.onopen = null;
      try { ws.close(); } catch (e) { /* already closed */ }
      ws = null;
    }
    wsOpen = false;
  }

  function connectWs(sel) {
    closeWs();
    if (!current || sel !== selSeq) return;
    renderState();
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const q = new URLSearchParams({ exchange: current.exchange, symbol: current.symbol, interval });
    const socket = new WebSocket(`${proto}//${location.host}/ws?${q}`);
    ws = socket;
    socket.onopen = () => {
      wsAttempt = 0;
      wsOpen = true;
      lastMsgAt = Date.now();
      feed = null;
      renderState();
      loadHistory(); // every (re)connect: what closed meanwhile is fetched again
    };
    socket.onmessage = (e) => {
      if (sel !== selSeq) return;
      lastMsgAt = Date.now();
      const m = JSON.parse(e.data);
      if (m.type === "status") {
        const wasDown = feed && !feed.connected;
        feed = m;
        feedAt = Date.now();
        if (wasDown && m.connected) {
          // The feed is back. The gap row gets its final end with the next database batch.
          clearTimeout(reloadTimer);
          reloadTimer = setTimeout(loadHistory, 2500);
        }
        renderState();
        return;
      }
      if (m.type === "lagged") {
        setNote("lagged", { n: m.skipped }, 8);
        loadHistory();
        return;
      }
      growPrecision(m);
      const bar = barOf(m);
      if (loading) sinceOpen.push(bar); // only while a history request is out
      applyBar(bar);
      // The newest trade shows in "Last"; an older candle never moves it back.
      if (!lastCandle || m.last_ts_ms >= lastCandle.last_ts_ms) lastCandle = m;
      renderLast();
    };
    socket.onclose = () => {
      if (sel !== selSeq) return;
      wsOpen = false;
      wsAttempt += 1;
      renderState();
      wsTimer = setTimeout(() => connectWs(sel), Math.min(10000, 500 * 2 ** wsAttempt) * (0.5 + Math.random() / 2));
    };
  }

  function select() {
    const [exchange, symbol] = $("symbol").value.split("|");
    selSeq += 1;
    histSeq += 1;
    closeWs(); // the old socket goes first, so it cannot draw another market on this chart
    current = symbols.find((s) => s.exchange === exchange && s.symbol === symbol) || null;
    wsAttempt = 0;
    feed = null;
    lastBarTime = 0;
    precision = 2;
    barTimes.clear();
    incompleteTimes.clear();
    sinceOpen = [];
    lastCandle = null;
    lastGaps = [];
    lastIncomplete = 0;
    lastCandleCount = 1; // do not say "no candles" before the first answer
    series.applyOptions({ priceFormat: { type: "price", precision: 2, minMove: 0.01 } });
    series.setData([]);
    setNote(null);
    renderGaps();
    renderState();
    fitNext = true;
    loadHistory(); // at once, not only when the socket opens: the history works without it
    connectWs(selSeq);
  }

  /** Once a second: ages tick, a silent socket is dropped and opened again. */
  function tick() {
    if (wsOpen && Date.now() - lastMsgAt > 6000) {
      selSeq += 1; // the old socket's late events must not count
      wsOpen = false;
      closeWs();
      wsAttempt += 1;
      connectWs(selSeq);
    }
    renderState();
    renderGaps();
  }

  // ---------------------------------------------------------------- alerts
  // The message under the form is kept as a text key and its values, so a language switch can translate it.
  let msgNow = null;
  function setMsg(key, params) {
    msgNow = key ? { key, params } : null;
    const p = params && params.direction ? { ...params, dir: dirWord(params.direction) } : params;
    $("a-msg").textContent = msgNow ? t(key, p) : "";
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

  const marketOf = (exchange, symbol) => marketLabel(symbols.find((s) => s.exchange === exchange && s.symbol === symbol) || { exchange, symbol, source: exchange === "replay" ? "replay" : "live" });
  const dirWord = (d) => t(d === "above" ? "above" : "below");

  let alertsData = null; // null: not loaded yet
  let alertsShown = "";
  let outboxData = null;
  let outboxShown = "";

  async function loadAlerts() {
    try {
      alertsData = await api("/api/alerts");
      $("alerts-note").textContent = "";
    } catch (e) {
      $("alerts-note").textContent = alertsData === null ? t("listLoadFailed") : t("listFailed");
    }
    renderAlerts();
  }

  function renderAlerts() {
    if (alertsData === null) return;
    const signature = JSON.stringify([lang, alertsData.map((a) => [a.id, a.fired_ms, a.price])]);
    if (signature === alertsShown) return; // nothing changed: do not rebuild, so focus stays where it is
    const focused = document.activeElement && document.activeElement.dataset ? document.activeElement.dataset.alertId : null;
    const ul = $("alerts");
    ul.replaceChildren();
    if (alertsData.length === 0) ul.append(li(t("noAlerts")));
    for (const a of alertsData) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "small";
      btn.dataset.alertId = a.id;
      btn.textContent = t("remove");
      btn.setAttribute("aria-label", `${t("remove")}: ${a.symbol} ${dirWord(a.direction)} ${a.price}`);
      btn.onclick = () => removeAlert(a.id);
      ul.append(li(`${marketOf(a.exchange, a.symbol)} ${dirWord(a.direction)} ${a.price} · ${a.fired_ms ? t("fired") : t("active")}`, btn));
    }
    alertsShown = signature;
    if (focused) {
      const again = ul.querySelector(`button[data-alert-id="${CSS.escape(focused)}"]`) || ul.querySelector("button[data-alert-id]");
      if (again) again.focus();
      else $("alert-title").focus();
    }
  }

  async function removeAlert(id) {
    try {
      await api("/api/alerts/" + id, { method: "DELETE" });
    } catch (e) {
      if (e.status !== 404) {
        setMsg("removeFailed", { m: e.message });
        return;
      }
    }
    setMsg("removed");
    await loadAlerts();
  }

  async function loadOutbox() {
    try {
      outboxData = await api("/api/outbox");
      $("outbox-note").textContent = "";
    } catch (e) {
      $("outbox-note").textContent = outboxData === null ? t("listLoadFailed") : t("listFailed");
    }
    renderOutbox();
  }

  /** The line of the outbox in the page's language, from the fields the server saved with it. */
  function outboxLine(o) {
    const d = o.data;
    if (!d || !d.symbol) return o.text;
    let text = t("outboxLine", { market: marketOf(d.exchange, d.symbol), dir: dirWord(d.direction), threshold: d.threshold, price: d.price });
    if (d.replay) text += ` [${t("replayName")}]`;
    if (d.delivery) {
      const key = "delivered_" + d.delivery;
      text += ` - ${T.en[key] ? t(key) : d.delivery}`;
    }
    return text;
  }

  function renderOutbox() {
    if (outboxData === null) return;
    const signature = JSON.stringify([lang, outboxData.map((o) => [o.id, o.text])]);
    if (signature === outboxShown) return;
    const ul = $("outbox");
    ul.replaceChildren();
    if (outboxData.length === 0) ul.append(li(t("noOutbox")));
    for (const o of outboxData) {
      const when = document.createElement("span");
      when.className = "when";
      when.textContent = fmt.dateTime(o.created_ms);
      ul.append(li(outboxLine(o), when));
    }
    outboxShown = signature;
  }

  $("alert-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const parsed = parsePrice($("a-price").value);
    if (!parsed.ok) {
      setMsg(parsed.reason);
      $("a-price").focus();
      return;
    }
    const kind = $("a-target").value;
    const target = kind === "webhook" ? { kind, url: $("a-extra").value.trim() } : kind === "telegram" ? { kind, chat_id: $("a-extra").value.trim() } : { kind: "outbox" };
    try {
      const made = await api("/api/alerts", { method: "POST", body: JSON.stringify({ exchange: current.exchange, symbol: current.symbol, direction: $("a-direction").value, price: parsed.value, target }) });
      setMsg("created", { symbol: made.symbol, direction: made.direction, price: made.price });
      $("a-price").value = "";
      loadAlerts();
    } catch (err) {
      setMsg("error", { m: err.message });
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
    for (const s of symbols) $("symbol").add(new Option(marketLabel(s), `${s.exchange}|${s.symbol}`));
    setupTargets();
    applyLang();
    select();
    loadAlerts();
    loadOutbox();
    setInterval(() => { loadOutbox(); loadAlerts(); }, 5000);
    setInterval(tick, 1000);
  }
  boot().catch((e) => { $("gaps").textContent = t("error", { m: e.message }); });
})();
