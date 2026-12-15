import { test } from "node:test";
import assert from "node:assert/strict";
import { build } from "esbuild";
import { chromium, webkit } from "playwright-core";

// Exercise the exact isolated HTML produced by the native entry point.
// React element creation and native messaging are the two test boundaries.
const bundle = await build({
  entryPoints: ["native.js"],
  write: false,
  platform: "node",
  format: "esm",
  bundle: true,
  plugins: [
    {
      name: "native",
      setup(b) {
        b.onResolve({ filter: /^react(?:-native(?:-webview)?)?$/ }, (args) => ({
          namespace: "native",
          path: args.path,
        }));
        b.onLoad({ filter: /.*/, namespace: "native" }, () => ({
          contents:
            "export const Platform={OS:'ios'},Text='Text',View='View',WebView='WebView',useMemo=f=>f(),useState=v=>[v,()=>{}];" +
            "export default {createElement:(type,props,child)=>({type,props,child})};",
        }));
      },
    },
  ],
});
const { ResponseBlock } = await import(
  "data:text/javascript;base64," +
    Buffer.from(bundle.outputFiles[0].text).toString("base64")
);
const block = {
  version: 1,
  type: "mini_app",
  title: "Capacity </script><script>window.unsafe=true</script>",
  fallback: "Two units",
  program: 'const n=values.units*2;return [{title:"Places",value:n}]',
  label: "Review",
  ask: "Check capacity",
  fields: [{ key: "units", label: "Units", min: 1, max: 8, step: 1, value: 2 }],
};

test("native policy keeps programs inactive and checks bridge messages", () => {
  const requests = [];
  assert.equal(ResponseBlock({ block, allowMiniApps: false }).type, "Text");
  const {
    child: { props },
  } = ResponseBlock({ block, onAsk: (text) => requests.push(text) });
  assert.equal(props.allowFileAccess, false);
  assert.equal(
    props.onShouldStartLoadWithRequest({ url: "https://example.org" }),
    false,
  );
  props.onMessage({
    nativeEvent: { data: JSON.stringify({ ask: "unrelated" }) },
  });
  assert.deepEqual(requests, []);
});

for (const engine of process.env.OA_WEBKIT ? [chromium, webkit] : [chromium]) {
  test(
    "embedded response in " +
      engine.name() +
      " renders, calculates and proposes exactly one follow-up",
    async (t) => {
      const browser = await engine.launch(
        engine === webkit
          ? { executablePath: process.env.OA_WEBKIT, headless: true }
          : { channel: "chrome", headless: true },
      );
      t.after(() => browser.close());
      const page = await browser.newPage({
        viewport: { width: 390, height: 800 },
      });
      page.setDefaultTimeout(3500);
      const {
        child: { props },
      } = ResponseBlock({ block, onAsk: () => {} });
      await page.evaluate(() => {
        window.messages = [];
        window.ReactNativeWebView = {
          postMessage: (text) => window.messages.push(JSON.parse(text)),
        };
      });
      await page.setContent(props.source.html);
      await page.getByRole("slider").press("ArrowRight");
      assert.equal(await page.locator("td").innerText(), "6");
      await page.getByRole("button", { name: "Review" }).dblclick();
      const result = await page.evaluate(() => ({
        unsafe: !!window.unsafe,
        asks: window.messages.filter((m) => m.ask).map((m) => m.ask),
      }));
      assert.deepEqual(result, {
        unsafe: false,
        asks: ["Check capacity\nUnits = 3"],
      });
    },
  );
}
