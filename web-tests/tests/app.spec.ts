import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";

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

async function ready(page: Page) {
  await page.goto("/");
  await expect(page.locator("#status")).toHaveText(/Replay data|Live/, { timeout: 20_000 });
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

test("a price alert fires and shows up in the outbox", async ({ page }) => {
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

test("screenshots at 390 and 1440 px", async ({ page }) => {
  for (const [width, height] of [[390, 844], [1440, 960]]) {
    await page.setViewportSize({ width, height });
    await ready(page);
    await page.locator("#a-price").fill("0.01");
    await page.getByRole("button", { name: "Add alert" }).click();
    await expect(page.locator("#outbox li").first()).toContainText("replay data", { timeout: 20_000 });
    await page.screenshot({ path: `shots/${width}.png`, fullPage: true });
  }
});
