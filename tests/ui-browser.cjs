/** Run from the repository root with Playwright available, without a cluster or HTTP listener. */
const { chromium } = require("playwright");
const { execFileSync } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const os = require("node:os");
const { pathToFileURL } = require("node:url");

// Fields below 16 px make iOS zoom the page.
async function touch(browser, directory) {
  const page = await browser.newPage({viewport: {width: 320, height: 700}, hasTouch: true, isMobile: true, offline: true});
  await page.goto(pathToFileURL(path.join(directory, "report.html")).href);
  const fields = await page.locator(".report-dates :is(input,button), #app-filters :is(input,select,button), .appearance select")
    .evaluateAll(all => all.map(el => [el.name || el.textContent, parseFloat(getComputedStyle(el).fontSize), el.getBoundingClientRect().height]));
  assert.equal(fields.length, 9);
  for (const [name, size, height] of fields) assert.ok(size >= 16 && height >= 44, `${name}: ${size}px, ${height}px high`);
  const overflow = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
  assert.ok(overflow <= 1, "touch viewport overflows by " + overflow);
  await page.close();
}

async function check(browser, directory, width, zoom) {
  const timezoneId = zoom === 2 ? "America/New_York" : "Europe/Madrid";
  const page = await browser.newPage({timezoneId, locale: "en-GB", viewport: {width: width / zoom, height: 900 / zoom}, deviceScaleFactor: zoom, offline: true});
  const errors = [];
  page.on("pageerror", e => errors.push(e.message));
  page.setDefaultTimeout(5000);
  await page.clock.install({time: new Date(1793491200 * 1000)});
  async function load(file) {
    await page.goto(pathToFileURL(path.join(directory, file + ".html")).href);
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
    assert.ok(overflow <= 1, file + " viewport overflows by " + overflow);
  }
  async function tabTo(selector) {
    for (let i=0; i<100; i++) {
      if (await page.evaluate(s => document.activeElement.matches(s), selector)) {
        const outline = await page.evaluate(() => getComputedStyle(document.activeElement).outlineStyle);
        assert.notEqual(outline, "none", selector + " needs a visible focus outline");
        return;
      }
      await page.keyboard.press("Tab");
    }
    assert.fail("Cannot tab to " + selector);
  }
  await load("report");
  await tabTo("[name=appearance]");
  await page.keyboard.press("d");
  assert.equal(await page.locator("html").getAttribute("data-appearance"), "dark");
  await tabTo("#apps summary");
  await page.keyboard.press("Enter");
  assert.equal(await page.locator("#apps details[open]").count(), 1);
  assert.match(await page.locator("#apps summary").first().innerText(), /Estimated USD/);
  await page.locator("#app-filters select[name=coverage]").selectOption("partial");
  assert.equal(await page.locator("#apps details:visible").count(), 3);
  const partial = await page.locator("#apps details:visible summary").first().ariaSnapshot();
  for (const phrase of ["app-47", "request", "of known spend", "Estimated USD", "partial"]) {
    assert.equal(partial.split(phrase).length - 1, 1, partial);
  }
  assert.match(await page.locator("output").innerText(), /3 matching apps · 3 calls/);
  await page.locator("#app-filters select[name=provider]").selectOption("cloud");
  assert.equal(await page.locator("#apps details:visible").count(), 0);
  await page.locator("#app-filters button").click();
  await page.locator("#apps details:visible").nth(49).waitFor();
  await page.clock.fastForward(45000);
  assert.match(await page.locator("p.period").innerText(), /Last refreshed 45 s ago ·/);
  await page.clock.fastForward(47000);
  assert.match(await page.locator("p.period.stale").innerText(), / 1 min ago · .*Stale snapshot/);
  await page.clock.fastForward(3 * 3600 * 1000);
  assert.deepEqual((await page.locator("p.period").innerText()).match(/\d+ \w+ ago/g), ["3 h ago"]);
  await page.locator("p.period a").click();
  assert.equal(await page.locator("[name=start]").inputValue(), "2026-11-01");
  const area = page.locator("#price-repairs textarea");
  if (width / zoom === 1280) assert.ok(await area.evaluate(el => el.scrollHeight <= el.clientHeight), "the template scrolls");
  await page.evaluate(() => Object.defineProperty(navigator, "clipboard",
    {configurable: true, value: {writeText: async text => { window.copied = text; }}}));
  const copy = page.getByRole("button", {name: "Copy template for model"});
  await copy.click();
  assert.equal(await page.locator("#price-repairs [role=status]").innerText(), "Copied.");
  assert.deepEqual(Object.keys(JSON.parse(await page.evaluate(() => copied))), ["unpriced"]);
  await page.evaluate(() => Object.defineProperty(navigator, "clipboard", {configurable: true, value: undefined}));
  await copy.click();
  assert.match(await page.locator("#price-repairs [role=status]").innerText(), /^Selected/);
  assert.equal(await area.evaluate(el => el.selectionEnd - el.selectionStart), (await area.inputValue()).length);
  await load("stale");
  if (width / zoom >= 960) {
    const title = await page.locator("h1").evaluate(el => el.getBoundingClientRect().height / parseFloat(getComputedStyle(el).lineHeight));
    assert.ok(title < 1.5, "the stale message squeezes the title");
  }
  await load("aliases");
  await tabTo("select[name=model]");
  await page.keyboard.press("s");
  assert.ok(await page.evaluate(() => document.activeElement.value));
  for (const name of ["high", "notes", "shopping"]) {
    assert.equal(await page.getByRole("combobox", {name:new RegExp("for " + name + "$")}).count(),1);
    assert.equal(await page.getByRole("button", {name:"Review destination for " + name}).count(),1);
  }
  // Only the first of two quick submissions leaves the page.
  await page.evaluate(() => {
    window.sent = 0;
    addEventListener("submit", e => { sent += !e.defaultPrevented; e.preventDefault(); });
  });
  const review = page.getByRole("button", {name:"Review destination for notes"});
  await review.dblclick();
  assert.equal(await page.evaluate(() => sent), 1);
  await page.evaluate(() => dispatchEvent(new Event("pageshow")));
  await review.click();
  assert.equal(await page.evaluate(() => sent), 2);
  await load("saved");
  await page.waitForFunction(() => document.activeElement.role === "status");
  assert.equal(await page.locator("#cap-app-spunto :focus").innerText(), "Spending cap saved.");
  assert.ok(await page.evaluate(() => {
    const box = document.activeElement.getBoundingClientRect();
    return box.top >= 0 && box.bottom <= innerHeight;
  }), "saved notice is off screen");
  await load("error");
  await page.waitForFunction(() => document.activeElement.id === "form-error");
  assert.equal(await page.getByRole("textbox",{name:"Soft USD for app spunto"}).inputValue(),"0,250");
  assert.equal(await page.locator("[aria-invalid=true]").count(), 1);
  assert.match(await page.locator("#cap-app-spunto").ariaSnapshot(), /Ambiguous amount/);
  assert.equal(await page.locator("#form-error a").getAttribute("href"), "#cap-app-spunto");
  const stamp = page.locator("time[data-local]:visible").first();
  assert.equal(await stamp.getAttribute("datetime"), "2026-10-25T01:00:00+00:00");
  const window = await stamp.locator("..").innerText();
  assert.match(window, /2026-10-25 01:00 UTC/);
  assert.match(window, zoom === 2 ? /24\/10\/2026, 21:00:00 local/ : /25\/10\/2026, 02:00:00 local/);
  await tabTo("[name=soft]");
  await page.keyboard.press("Tab");
  assert.equal(await page.evaluate(() => document.activeElement.name),"hard");
  assert.deepEqual(errors, []);
  console.log("Passed", width, "device pixels, zoom", zoom);
  await page.close();
}

(async () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "svincolo-fixture-"));
  let browser;
  try {
    execFileSync("python3", ["-B", "tests/ui_fixture.py",directory]);
    browser = await chromium.launch({executablePath: process.env.CHROMIUM});
    await touch(browser, directory);
    for (const [width, zoom] of [[320,1],[960,1],[1280,1],[1280,2]]) await check(browser,directory,width,zoom);
  } finally {
    if (browser) await browser.close();
    fs.rmSync(directory, {recursive:true,force:true});
  }
})().catch(err => {console.error(err); process.exitCode = 1;});
