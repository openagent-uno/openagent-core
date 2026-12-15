import React, { useEffect, useRef } from "react";
import { mountResponse } from "./dom.js";

export function ResponseBlock({
  block,
  onAsk,
  theme,
  mapStyle,
  allowMiniApps,
  images,
  disabled,
}) {
  const ref = useRef(null),
    ask = useRef(onAsk);
  ask.current = onAsk;
  const canAsk = !!onAsk;
  const options = JSON.stringify({
    theme,
    mapStyle,
    allowMiniApps,
    images,
    disabled,
  });
  useEffect(
    () =>
      mountResponse(ref.current, block, {
        ...JSON.parse(options),
        onAsk: canAsk ? (text) => ask.current?.(text) : undefined,
      }),
    [block, options, canAsk],
  );
  return React.createElement("div", {
    ref,
    style: { minWidth: 0, width: "100%", margin: "6px 0" },
  });
}
