import { build } from "esbuild";
import { writeFile, readdir, unlink, readFile } from "node:fs/promises";
for (const name of await readdir("dist").catch(() => [])) {
  if (/^chunk-[A-Z0-9]+[.]js$/.test(name)) await unlink("dist/" + name);
}

const opts = {
  bundle: true,
  format: "esm",
  outdir: "dist",
  loader: { ".css": "text" },
  target: "es2022",
  external: ["react"],
  // Bundle the worker as an opaque source string. Host minifiers must
  // never rename its bindings together with unrelated application code.
  plugins: [
    {
      name: "isolated-worker",
      setup(b) {
        b.onLoad(
          { filter: /maplibre-gl-csp-worker[.]js$/ },
          async ({ path }) => ({
            contents: await readFile(path, "utf8"),
            loader: "text",
          }),
        );
      },
    },
  ],
  minify: true,
  legalComments: "eof",
};
await build({
  ...opts,
  entryPoints: ["index.js", "dom.js", "web.js"],
  splitting: true,
});
const browser = {
  ...opts,
  format: "iife",
  entryPoints: ["dom.js"],
  globalName: "OAUI",
  write: false,
};
const full = (await build(browser)).outputFiles[0].text;
const light = (
  await build({
    ...browser,
    plugins: [
      {
        name: "no-map",
        setup(b) {
          b.onResolve({ filter: /^maplibre-gl/ }, (args) => ({
            path: args.path,
            namespace: "empty",
          }));
          b.onLoad({ filter: /.*/, namespace: "empty" }, () => ({
            contents: 'export default ""',
          }));
        },
      },
    ],
  })
).outputFiles[0].text;
await writeFile("dist/browser.js", full);
await writeFile(
  "dist/embedded.js",
  "export const runtime=" +
    JSON.stringify(light) +
    ", mapRuntime=" +
    JSON.stringify(full) +
    ";\n",
);
