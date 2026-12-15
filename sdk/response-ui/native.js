import React, { useMemo, useState } from "react";
import { Platform, Text, View } from "react-native";
import { WebView } from "react-native-webview";
import { validateBlock } from "./dist/index.js";
import { runtime, mapRuntime } from "./dist/embedded.js";

function documentFor(data, style) {
  const escape = (s) =>
    s
      .replace(/</g, "\\u003c")
      .replace(/\u2028/g, "\\u2028")
      .replace(/\u2029/g, "\\u2029");
  const useMap = data.block.type === "places" && style !== false;
  let source = "https://tiles.openfreemap.org";
  if (useMap && style) {
    try {
      const url = new URL(style);
      if (url.protocol !== "https:") return "";
      source = url.origin;
    } catch {
      return "";
    }
  }
  const csp =
    "default-src 'none'; base-uri 'none'; form-action 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; " +
    "worker-src blob:; font-src data:; connect-src " +
    (useMap ? source : "'none'") +
    "; img-src data: blob: https:";
  // Only the fixed, bundled renderer is script. The model's program is data
  // consumed by the same bounded expression interpreter used on the web.
  return (
    '<!doctype html><meta charset=utf-8><meta name="viewport" content="width=device-width,initial-scale=1">' +
    '<meta http-equiv="Content-Security-Policy" content="' +
    csp +
    '"><style>body{margin:0;font:15px system-ui,sans-serif}</style>' +
    "<main></main><script>" +
    (useMap ? mapRuntime : runtime).replace(/<\/script/gi, "<\\/script") +
    ";const data=JSON.parse(" +
    escape(JSON.stringify(JSON.stringify(data))) +
    ");" +
    "const send=msg=>window.ReactNativeWebView.postMessage(JSON.stringify(msg));" +
    'const root=document.querySelector("main");new ResizeObserver(()=>send({height:root.scrollHeight})).observe(root);' +
    "OAUI.mountResponse(root,data.block,{...data.options,onAsk:data.actions?ask=>send({ask}):undefined});</script>"
  );
}

export function ResponseBlock({
  block,
  theme,
  allowMiniApps,
  mapStyle,
  disabled,
  images,
  onAsk,
}) {
  const [height, setHeight] = useState(320),
    [failed, setFailed] = useState("");
  const safe = validateBlock(block, { disabled, allowMiniApps });
  const json = JSON.stringify({
    block: safe,
    actions: !!onAsk,
    options: { mapStyle, theme, images, disabled, allowMiniApps },
  });
  const source = useMemo(
    () => ({ html: safe ? documentFor(JSON.parse(json), mapStyle) : "" }),
    [json, mapStyle],
  );
  const fallback = typeof block?.fallback === "string" ? block.fallback : "";
  if (!source.html || failed === json)
    return React.createElement(
      Text,
      { style: { color: theme?.color } },
      fallback,
    );
  const onMessage = (event) => {
    try {
      const msg = JSON.parse(event.nativeEvent.data);
      if (Number.isFinite(msg.height) && msg.height > 0)
        setHeight(Math.min(900, Math.ceil(msg.height) + 2));
      if (typeof msg.ask === "string" && msg.ask.length <= 3200 && onAsk) {
        const allowed =
          safe.refreshAsk === msg.ask ||
          safe.items?.some((i) => i.ask === msg.ask) ||
          (safe.ask &&
            (safe.ask === msg.ask ||
              (safe.fields && msg.ask.startsWith(safe.ask + "\n"))));
        if (allowed) onAsk(msg.ask);
      }
    } catch {
      /* Ignore messages from an unavailable view. */
    }
  };
  return React.createElement(
    View,
    { style: { height, width: "100%", marginVertical: 6 } },
    React.createElement(WebView, {
      source,
      onMessage,
      incognito: true,
      sharedCookiesEnabled: false,
      thirdPartyCookiesEnabled: false,
      domStorageEnabled: false,
      allowFileAccess: false,
      allowFileAccessFromFileURLs: false,
      allowUniversalAccessFromFileURLs: false,
      mixedContentMode: "never",
      originWhitelist: ["*"],
      onShouldStartLoadWithRequest: (r) =>
        r.url === "about:blank" || r.url.startsWith("about:blank#"),
      onOpenWindow: () => {},
      setSupportMultipleWindows: true,
      onError: () => setFailed(json),
      onRenderProcessGone: () => setFailed(json),
      onContentProcessDidTerminate: () => setFailed(json),
      scrollEnabled: height >= 900 || Platform.OS === "android",
      style: { backgroundColor: "transparent" },
    }),
  );
}
