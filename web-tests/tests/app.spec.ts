import AxeBuilder from "@axe-core/playwright";
import { expect, test as base, type Page } from "@playwright/test";

/** Every test also fails on a page error or a console error (a CSP block, an uncaught exception). */
const test = base.extend<{ pageProblems: string[] }>({
  pageProblems: [
    async ({ page }, use) => {
      const problems: string[] = [];
      page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
      page.on("console", (m) => {
        if (m.type() === "error") problems.push(`console: ${m.text()}`);
      });
      await use(problems);
      expect(problems, "page errors and console errors").toEqual([]);
    },
    { auto: true },
  ],
});

/** Things a reader notices: sideways scroll, content past the edge, clipped text, small scroll boxes. */
async function layoutProblems(page: Page): Promise<string[]> {
  return page.evaluate(() => {
    const out: string[] = [];
    const vw = document.documentElement.clientWidth;
    const name = (el: Element) => `${el.tagName.toLowerCase()}${el.id ? `#${el.id}` : ""}.${String(el.getAttribute("class") ?? "").split(" ").slice(0, 2).join(".")}`;
    if (document.documentElement.scrollWidth > vw) out.push(`page scrolls sideways (${document.documentElement.scrollWidth} > ${vw})`);
    for (const el of Array.from(document.body.querySelectorAll("*"))) {
      const style = getComputedStyle(el);
      if (style.display === "none" || style.visibility === "hidden") continue;
      if (el.closest("#chart, .sr, .skip")) continue; // the chart library draws its own canvases
      const box = el.getBoundingClientRect();
      if (box.width === 0 || box.height === 0) continue;
      if (box.right > vw + 1 || box.left < -1) out.push(`${name(el)} sticks out (${Math.round(box.left)}..${Math.round(box.right)} of ${vw})`);
      const scrollsX = /auto|scroll/.test(style.overflowX) && el.scrollWidth > el.clientWidth + 1;
      const scrollsY = /auto|scroll/.test(style.overflowY) && el.scrollHeight > el.clientHeight + 1 && el.clientHeight < 240;
      if (scrollsX) out.push(`${name(el)} scrolls sideways inside itself`);
      if (scrollsY) out.push(`${name(el)} is a small scroll box`);
      const clips = /hidden|clip/.test(style.overflowX) && el.scrollWidth > el.clientWidth + 1 && style.textOverflow !== "ellipsis";
      if (clips && el.children.length === 0 && el.tagName !== "INPUT" && el.tagName !== "SELECT") out.push(`${name(el)} clips its text`);
    }
    return out.slice(0, 12);
  });
}

async function ready(page: Page, status: RegExp = /^(Replay data|Live)$/) {
  await page.goto("/");
  await expect(page.locator("#status")).toHaveText(status, { timeout: 20_000 });
  await expect(page.locator("#last")).toContainText("Last", { timeout: 20_000 });
}

const WIDTHS = [320, 390, 600, 768, 900, 962, 1024, 1100, 1366, 1920];

test.describe("the page at every width", () => {
  for (const height of [900, 700]) {
    for (const width of WIDTHS) {
      test(`${width}x${height}`, async ({ page }) => {
        await page.setViewportSize({ width, height });
        await ready(page);
        expect(await layoutProblems(page), "empty alerts and outbox").toEqual([]);
        // A long text in the alert form and in both languages.
        await page.locator("#a-price").fill("123456789012345678901234567890");
        await page.locator("#lang").click();
        await expect(page.locator("html")).toHaveAttribute("lang", "uk");
        expect(await layoutProblems(page), "Ukrainian, long price").toEqual([]);
        await page.locator("#lang").click();
      });
    }
  }
});

test("it is labelled as replay data and shows live updates", async ({ page }) => {
  await ready(page);
  await expect(page.locator("#replay-banner")).toBeVisible();
  await expect(page.locator("#status")).toHaveText("Replay data");
  const before = await page.locator("#last").textContent();
  await expect.poll(async () => page.locator("#last").textContent(), { timeout: 15_000 }).not.toBe(before);
  await expect(page.locator("#chart canvas").first()).toBeVisible();
  await page.getByLabel("1m").check();
  await expect(page.locator("#chart canvas").first()).toBeVisible();
});

test("a price alert fires and shows up in the outbox", async ({ page, pageProblems }) => {
  await ready(page);
  // A bad price is refused with a message.
  await page.locator("#a-price").fill("abc");
  await page.getByRole("button", { name: "Add alert" }).click();
  await expect(page.locator("#a-msg")).toContainText("above zero");
  // "Above 0.01" is true as soon as a price arrives, so the alert fires within a few seconds.
  await page.locator("#a-price").fill("0.01");
  await page.getByRole("button", { name: "Add alert" }).click();
  await expect(page.locator("#a-msg")).toContainText("Alert added");
  await expect(page.locator("#alerts li").first()).toContainText("0.01");
  await expect(page.locator("#outbox li").first()).toContainText("replay data", { timeout: 20_000 });
  await expect(page.locator("#alerts li").first()).toContainText("fired", { timeout: 20_000 });
  // The five-alert limit is reported, not silent.
  await page.locator("#a-direction").selectOption("below");
  for (let i = 0; i < 5; i++) {
    await page.locator("#a-price").fill(`${1 + i}`);
    await page.getByRole("button", { name: "Add alert" }).click();
    await expect(page.locator("#a-price")).toHaveValue(""); // the page clears the field when the alert was accepted
  }
  await page.locator("#a-price").fill("6");
  await page.getByRole("button", { name: "Add alert" }).click();
  await expect(page.locator("#a-msg")).toContainText(/limit/i);
  // The browser logs the refused request itself (429, the limit of 5 alerts); that one message is expected here.
  pageProblems.splice(0, pageProblems.length, ...pageProblems.filter((p) => !p.includes("429")));
  await page.getByRole("button", { name: /Remove/ }).first().click();
  await expect(page.locator("#a-msg")).toContainText("removed");
});

test("the page switches to Ukrainian and back", async ({ page }) => {
  await ready(page);
  await page.locator("#lang").click();
  await expect(page.locator("#alert-title")).toHaveText("Цінові сповіщення");
  await expect(page.locator("#status")).toHaveText("Дані повтору");
  await page.reload();
  await expect(page.locator("#alert-title")).toHaveText("Цінові сповіщення");
  await page.locator("#lang").click();
  await expect(page.locator("#alert-title")).toHaveText("Price alerts");
});

test("no serious accessibility problems, in both languages", async ({ page }) => {
  await ready(page);
  for (const lang of ["en", "uk"]) {
    const results = await new AxeBuilder({ page }).withTags(["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa"]).analyze();
    const serious = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(serious.map((v) => `${v.id}: ${v.help} (${v.nodes.map((n) => n.target.join(" ")).slice(0, 3).join(", ")})`), `axe in ${lang}`).toEqual([]);
    await page.locator("#lang").click();
  }
});

/** A state that looks alive: real-looking price, the alert fired and shown in the outbox. */
for (const [width, height] of [[390, 720], [1440, 720]]) {
  test(`screenshot at ${width} px`, async ({ page }) => {
    await page.setViewportSize({ width, height });
    await ready(page);
    const last = (await page.locator("#last").textContent()) ?? "";
    const price = /Last ([0-9.]+)/.exec(last)?.[1];
    expect(price, "the page shows a price").toBeTruthy();
    // An alert 0.5% under the price, "above", fires on the next move up; one at 0.01 fires at once.
    await page.locator("#a-price").fill("0.01");
    await page.getByRole("button", { name: "Add alert" }).click();
    await expect(page.locator("#a-msg")).toContainText("Alert added");
    await expect(page.locator("#alerts li").first()).toContainText("fired", { timeout: 20_000 });
    await expect(page.locator("#outbox li").first()).toContainText("replay data", { timeout: 20_000 });
    await page.waitForTimeout(1500); // a few more candles on the chart
    await page.screenshot({ path: `shots/${width}.png`, fullPage: true });
  });
}

test("the TradingView logo is shown inside the chart, with a link", async ({ page }) => {
  await ready(page);
  const logo = page.locator("#tv-attr-logo");
  await expect(logo).toBeVisible();
  const [chart, box] = [await page.locator("#chart").boundingBox(), await logo.boundingBox()];
  expect(box && chart && box.x >= chart.x && box.y >= chart.y && box.x + box.width <= chart.x + chart.width + 1 && box.y + box.height <= chart.y + chart.height + 1).toBeTruthy();
  await expect(page.getByRole("link", { name: /TradingView Lightweight Charts/ })).toHaveAttribute("href", "https://www.tradingview.com/");
  await expect(page.locator("footer")).toContainText("Copyright");
});

test("the badge does not say Live when the exchange feed is down, in trouble or quiet", async ({ page }) => {
  // Put a doctored feed state in front of the page's own socket.
  let doctor = (v: Record<string, unknown>) => v;
  await page.routeWebSocket(/\/ws/, (ws) => {
    const server = ws.connectToServer();
    server.onMessage((m) => {
      const v = JSON.parse(String(m));
      ws.send(v.type === "status" ? JSON.stringify(doctor(v)) : String(m));
    });
    ws.onMessage((m) => server.send(m));
  });
  doctor = (v) => ({ ...v, connected: false, last_change_ms: Date.now() - 90_000 });
  await ready(page, /^Exchange feed down since \d\d:\d\d:\d\d UTC$/);
  await expect(page.locator("#status")).not.toHaveText(/^Live$|^Replay data$/);
  doctor = (v) => ({ ...v, connected: true, error: "Currency pair not supported XXX/USD" });
  await expect(page.locator("#status")).toContainText("Exchange error", { timeout: 10_000 });
  doctor = (v) => ({ ...v, connected: true, error: null, last_trade_ms: Number(v.now_ms) - 120_000 });
  await expect(page.locator("#status")).toContainText(/No trades for \d+ s/, { timeout: 10_000 });
  doctor = (v) => v;
  await expect(page.locator("#status")).toHaveText("Replay data", { timeout: 10_000 });
});

test("a gap note and incomplete candles stay on the page while live updates arrive", async ({ page }) => {
  const now = Date.now();
  await page.route("**/api/candles*", (route) =>
    route.fulfill({
      json: {
        candles: [0, 1, 2].map((i) => ({ exchange: "replay", symbol: "BTC/USD", interval: "1s", open_ms: now - (10 - i) * 1000, open: "100", high: "101", low: "99", close: "100.5", volume: "1", trades: 1, first_ts_ms: now, last_ts_ms: now, closed: true, incomplete: i === 1 })),
        next_before: null,
        gaps: [{ exchange: "replay", symbol: "BTC/USD", from_ms: now - 60_000, to_ms: now - 30_000, reason: "disconnected" }],
      },
    }),
  );
  await page.goto("/");
  await expect(page.locator("#gaps")).toContainText("No data from");
  await expect(page.locator("#gaps")).toContainText("connection lost");
  await expect(page.locator("#gaps")).toContainText("Incomplete candles: 1");
  const before = await page.locator("#last").textContent();
  await expect.poll(async () => page.locator("#last").textContent(), { timeout: 15_000 }).not.toBe(before);
  await expect(page.locator("#gaps")).toContainText("No data from"); // a live message did not wipe it
});

test("switching the market and the candle length keeps the page consistent", async ({ page }) => {
  await ready(page);
  await page.locator("#symbol").selectOption({ index: 1 });
  await page.getByLabel("1m").check();
  await page.getByLabel("1s").check();
  await page.locator("#symbol").selectOption({ index: 0 });
  await expect(page.locator("#status")).toHaveText("Replay data", { timeout: 15_000 });
  await expect(page.locator("#last")).toContainText("Last");
});

test("every time on the page is UTC and says so", async ({ page }) => {
  await ready(page);
  await expect(page.locator("#tz")).toContainText("UTC");
  await page.locator("#a-price").fill("0.01");
  await page.getByRole("button", { name: "Add alert" }).click();
  await expect(page.locator("#outbox li").first()).toContainText(/\d\d\/\d\d\/\d{4}, \d\d:\d\d:\d\d UTC/, { timeout: 20_000 });
});

test("prices are read the way a person writes them", async ({ page }) => {
  await ready(page);
  const parse = (text: string) => page.evaluate((t) => (window as any).__cw.parsePrice(t), text);
  expect(await parse("65000.5")).toEqual({ ok: true, value: "65000.5" });
  expect(await parse("0,5")).toEqual({ ok: true, value: "0.5" });
  expect(await parse("65000,5")).toEqual({ ok: true, value: "65000.5" });
  expect((await parse("70,000")) as { reason: string }).toMatchObject({ ok: false, reason: "price_thousands" });
  expect((await parse("1,234,567.5")) as { reason: string }).toMatchObject({ ok: false, reason: "price_thousands" });
  expect(await parse("abc")).toMatchObject({ ok: false });
  expect(await parse("0")).toMatchObject({ ok: false });
  await page.locator("#a-price").fill("70,000");
  await page.getByRole("button", { name: "Add alert" }).click();
  await expect(page.locator("#a-msg")).toContainText("thousands separator");
});

test("a failed remove says so and keeps the alert in the list", async ({ page, pageProblems }) => {
  await ready(page);
  await page.locator("#a-direction").selectOption("below");
  await page.locator("#a-price").fill("0.02");
  await page.getByRole("button", { name: "Add alert" }).click();
  await expect(page.locator("#alerts li").first()).toContainText("0.02");
  await page.route("**/api/alerts/*", (route) => (route.request().method() === "DELETE" ? route.fulfill({ status: 500, json: { error: "something went wrong" } }) : route.continue()));
  await page.getByRole("button", { name: /Remove/ }).first().click();
  await expect(page.locator("#a-msg")).toContainText("Could not remove");
  await expect(page.locator("#alerts li").first()).toContainText("0.02");
  await page.unroute("**/api/alerts/*");
  await page.getByRole("button", { name: /Remove/ }).first().click();
  await expect(page.locator("#a-msg")).toContainText("removed");
  // The browser logs the doctored 500 itself; that one message is expected here.
  pageProblems.splice(0, pageProblems.length, ...pageProblems.filter((p) => !p.includes("500")));
});

test("the Ukrainian page is Ukrainian in every visible word", async ({ page }) => {
  await ready(page);
  await page.locator("#a-price").fill("0.01");
  await page.getByRole("button", { name: "Add alert" }).click();
  await expect(page.locator("#outbox li").first()).toContainText("replay data", { timeout: 20_000 });
  await page.locator("#lang").click();
  await expect(page.locator("#status")).toHaveText("Дані повтору");
  await expect(page.locator("#outbox li").first()).toContainText("дані повтору");
  const words = await page.evaluate(() => {
    const out: string[] = [];
    const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
    for (let n = walker.nextNode(); n; n = walker.nextNode()) {
      const el = n.parentElement;
      if (!el || el.closest("#chart, script, style, noscript")) continue;
      const text = (n.textContent ?? "").trim();
      if (text) out.push(text);
    }
    for (const el of Array.from(document.querySelectorAll("[aria-label]"))) {
      if (!el.closest("#chart")) out.push(el.getAttribute("aria-label") ?? "");
    }
    for (const o of Array.from(document.querySelectorAll("option"))) out.push(o.textContent ?? "");
    return out;
  });
  const allowed = new Set(["Candlewire", "Telegram", "TradingView", "Lightweight", "Charts", "UTC", "BTC", "ETH", "USD", "UK", "EN", "Copyright", "Inc", "English"]);
  const english = words.flatMap((w) => w.split(/[^A-Za-z]+/)).filter((w) => w.length > 2 && !allowed.has(w));
  expect(english, "English words left on the Ukrainian page").toEqual([]);
});
