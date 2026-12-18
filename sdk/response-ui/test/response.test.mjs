import { test } from "node:test";
import assert from "node:assert/strict";
import { chromium } from "playwright-core";
import {
  parseResponse,
  orderedResponseParts,
  validateBlock,
  responseInstructions,
} from "../dist/index.js";
import { compute } from "../program.js";

const places = {
  version: 1,
  type: "places",
  title: "Negozi di design",
  fallback: "Due negozi",
  items: [
    {
      title: "Atelier",
      lat: 45.47,
      lon: 9.19,
      badge: "1 km",
      subtitle: "Via Milano 5",
      ask: "Orari di Atelier",
      label: "Orari",
    },
    { title: "Spazio", lat: 45.48, lon: 9.18, subtitle: "Corso Italia 1" },
  ],
};
const form = {
  version: 1,
  type: "form",
  title: "Totale",
  fallback: "Due pezzi",
  formula: "count*24",
  fields: [
    { label: "Pezzi", key: "count", min: 1, max: 10, step: 1, value: 2 },
  ],
};
test("capabilities, ordered assets, malformed responses and replay", () => {
  const fence = String.fromCharCode(96).repeat(3);
  const input =
    "a" + fence + "oa-ui\n" + JSON.stringify(places) + "\n" + fence + "b";
  const normal = parseResponse(input);
  assert.equal(normal.parts.length, 3);
  assert.equal(
    parseResponse(input, { disabled: ["places"] }).text,
    "aDue negozib",
  );
  assert.equal(responseInstructions({ disabled: ["ui"] }), "");
  assert.equal(
    parseResponse("before" + fence + 'oa-ui\n{"program":').text,
    "before",
  );
  assert.equal(
    validateBlock({ ...places, items: [{ title: "bad", lat: 91, lon: 0 }] }),
    null,
  );
  const a = { kind: "attachment", attachment: { artifact_id: "a" } };
  assert.deepEqual(
    orderedResponseParts(
      [a, ...normal.parts, a, { ...a, attachment: { artifact_id: "b" } }],
      ["a"],
    ),
    [{ kind: "attachment", id: "a" }, ...normal.parts],
  );
  assert.deepEqual(
    orderedResponseParts([a], ["a"], { disabled: ["file"] }),
    [],
  );
});
test("calculations cannot access the host, network, functions or unbounded loops", () => {
  assert.equal(compute("Math.round(x/2)", { x: 3 }), 2);
  for (const expr of [
    "globalThis",
    'fetch("x")',
    "this",
    'Math.constructor("return 1")()',
    "1/0",
    "(()=>1)()",
  ])
    assert.throws(() => compute(expr, {}));
  assert.throws(() => compute("while(true){}", {}, true));
  assert.deepEqual(
    compute(
      'const n=values.x*2;return [{title:"Result",value:n}];',
      { x: 4 },
      true,
    ).map((i) => i.value),
    [8],
  );
});
test("render and interact at phone width using the distributed browser bundle", async (t) => {
  const browser = await chromium.launch({
    channel: process.env.CHROME_CHANNEL || "chrome",
    headless: true,
    args: ["--enable-unsafe-swiftshader"],
  });
  t.after(() => browser.close());
  const page = await browser.newPage({ viewport: { width: 390, height: 840 } });
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  page.setDefaultTimeout(4000);
  await page.setContent(
    '<html lang=it><body style="font:15px system-ui"><main></main></body></html>',
  );
  await page.addScriptTag({ path: "dist/browser.js" });
  const show = (block) =>
    page.evaluate((block) => {
      window.dispose?.();
      window.asks = [];
      window.dispose = window.OAUI.mountResponse(
        document.querySelector("main"),
        block,
        { onAsk: (text) => window.asks.push(text) },
      );
    }, block);
  const tiles = "https://tiles.openfreemap.org/**";
  await page.route(tiles, (route) => route.fulfill({
    headers: { "access-control-allow-origin": "*" },
    json: { version: 8, sources: {}, layers: [{ id: "bg", type: "background" }] },
  }));
  await show(places);
  const pins = page.locator("button.pin");
  const positions = () => pins.evaluateAll((elements) => elements.map((el) => {
    const frame = el.closest(".location").getBoundingClientRect();
    const pin = el.getBoundingClientRect();
    return [pin.left - frame.left, pin.top - frame.top, frame.right - pin.right, frame.bottom - pin.bottom];
  }));
  await pins.nth(1).waitFor();
  const fitted = await positions();
  assert.equal(fitted.length, 2);
  assert.ok(fitted.flat().every((gap) => gap >= 6));
  await pins.nth(1).click();
  assert.equal(await pins.nth(1).getAttribute("aria-pressed"), "true");
  assert.deepEqual(await positions(), fitted, "selecting a visible pin should not clip its neighbors");
  await page.getByRole("button", { name: "Precedente" }).click();
  assert.deepEqual(await positions(), fitted);
  // A manual zoom may hide both stops. The next selection still needs to be visible.
  await page.emulateMedia({ reducedMotion: "reduce" });
  const zoom = page.locator(".maplibregl-ctrl-zoom-in");
  await zoom.click();
  await page.waitForFunction(
    () => {
      const map = document.querySelector("main").shadowRoot.querySelector(".location");
      return map.querySelectorAll(".pin")[1].getBoundingClientRect().top < map.getBoundingClientRect().top;
    },
  );
  await page.getByRole("button", { name: "Successivo" }).click();
  const selected = (await positions())[1];
  assert.ok(selected.every((gap) => gap >= 6));
  await page.unroute(tiles);
  await page.route(tiles, (route) =>
    route.fulfill({ status: 403, body: "" }),
  );
  await show(places);
  await page.getByText("Mappa non disponibile").waitFor();
  await page.getByRole("button", { name: "Successivo" }).click();
  assert.equal(await page.locator("section.active h4").innerText(), "Spazio");
  await page.getByRole("button", { name: "Precedente" }).click();
  await page.getByRole("button", { name: "Orari di Atelier" }).click();
  assert.deepEqual(await page.evaluate(() => window.asks), [
    "Orari di Atelier",
  ]);
  await show(form);
  await page.getByRole("slider").press("ArrowRight");
  assert.equal(await page.locator("output").innerText(), "72");
  await show({
    ...form,
    type: "mini_app",
    program:
      'return [{title:"Primo",value:values.count},{title:"Secondo",value:3}]',
  });
  assert.equal(await page.locator("svg rect").count(), 2);
  await show({ ...form, type: "mini_app", program: "return window.document" });
  await page.getByText(form.fallback).waitFor();
  await show({
    ...places,
    type: "list",
    title: "<img onerror=alert(1)>",
    items: Array.from({ length: 8 }, (_, n) => ({ title: "Test " + n })),
  });
  await page.getByRole("searchbox").fill("Test 1");
  assert.equal(await page.locator("section:visible").count(), 1);
  assert.equal(await page.locator("img").count(), 0);
  assert.equal(await page.evaluate(() => document.body.scrollWidth), 390);
  const snapshot = {
    ...places,
    type: "list",
    checkedAt: "2026-05-12T10:15:30Z",
    refreshAsk: "Check availability",
    items: [
      { title: "Sky", color: "#083d9c" },
      { title: "Earth", color: "url(never)" },
    ],
  };
  await show(snapshot);
  assert.equal(
    await page.locator("time").getAttribute("datetime"),
    snapshot.checkedAt,
  );
  assert.equal(await page.locator(".swatch").count(), 1);
  assert.deepEqual(await page.evaluate(() => window.asks), []);
  await page.getByRole("button", { name: "Aggiorna" }).dblclick();
  assert.deepEqual(await page.evaluate(() => window.asks), [
    "Check availability",
  ]);
  await show(snapshot);
  assert.deepEqual(await page.evaluate(() => window.asks), []);
  await show({
    ...places,
    type: "table",
    items: [
      { title: "A", value: 12 },
      { title: "B", value: 2 },
    ],
  });
  const sort = page.getByRole("button", { name: "Ordina per valore" });
  for (const expected of ["B", "A", "A"]) {
    await sort.click();
    assert.equal(await page.locator("th").first().innerText(), expected);
  }
  await show({ ...places, type: "table" });
  await page.getByRole("searchbox").fill("Atelier");
  assert.equal(await page.locator("tr:visible").count(), 1);
  assert.deepEqual(errors, []);
});

test("list references survive ordered content and never grant commands", () => {
  const ref = {kind: "record", id: "obj_1", params: { category: "next" }};
  const list = (entity) => ({version:1, type:"list", title:"Results", fallback:"One",
    items:[{title:"One", entity, ask:"do it", label:"act"}]});
  const result = parseResponse("See\n```oa-ui\n" + JSON.stringify(list(ref)) + "\n```");
  const parts = orderedResponseParts([...result.parts,
    {kind:"attachment",attachment:{artifact_id:"approved"}}], ["approved"]);
  assert.deepEqual(parts.map(p=>p.kind), ["text","ui_block","attachment"]);
  assert.deepEqual(parts[1].block.items, [{title:"One",entity:ref}]);
  for (const entity of [null, [], {...ref,id:"https://example.test"}, {...ref,kind:"/route"},
    {...ref,id:"a\nb"}, {...ref,action:"go"}, {...ref,params:{x:1}},
    {...ref,params:JSON.parse('{"__proto__":"bad"}')}, {...ref,params:{x:"y".repeat(161)}}]) {
    assert.deepEqual(validateBlock(list(entity)).items, [{title:"One"}]);
  }
  assert.deepEqual(validateBlock(list(ref), {disabled:["entity"]}).items, [{title:"One"}]);
  assert.equal(validateBlock({...list(ref),type:"table"}).items[0].entity, undefined);
});
