import { validateBlock } from "./index.js";
import { compute } from "./program.js";
import css from "./response.css";
import mapCss from "maplibre-gl/dist/maplibre-gl.css";
import maplibregl from "maplibre-gl/dist/maplibre-gl-csp.js";
import workerCode from "maplibre-gl/dist/maplibre-gl-csp-worker.js";

let workerUrl;
function prepareMaps() {
  if (workerUrl) return;
  workerUrl = URL.createObjectURL(
    new Blob([workerCode], { type: "text/javascript" }),
  );
  maplibregl.setWorkerUrl(workerUrl);
}

function addFilter(parent, target, lang) {
  const input = node("input");
  input.type = "search";
  input.placeholder = lang.search;
  input.setAttribute("aria-label", lang.search);
  input.oninput = () => {
    const needle = input.value.trim().toLocaleLowerCase();
    for (const row of target.children)
      row.hidden = !row.textContent.toLocaleLowerCase().includes(needle);
  };
  parent.append(input);
}

const accent = "var(--accent)";
function node(tag, cls, text) {
  const el = document.createElement(tag);
  if (cls) el.className = cls;
  if (text !== undefined) el.textContent = String(text);
  return el;
}
function button(text, fn, cls = "", name = text) {
  const b = node("button", cls, text);
  b.type = "button";
  b.setAttribute("aria-label", name);
  b.addEventListener("click", fn);
  return b;
}

function chart(container, items, style, tableLabel) {
  const ns = "http://www.w3.org/2000/svg";
  function svg(tag, attrs) {
    const el = document.createElementNS(ns, tag);
    for (const [key, val] of Object.entries(attrs)) el.setAttribute(key, val);
    return el;
  }
  const points = items.map((i) => i.value),
    max = Math.max(...points, 0),
    min = Math.min(...points, 0);
  const y = (v) => 144 - ((v - min) / (max - min || 1)) * 130;
  const step = 310 / items.length,
    x = (i) => 5 + (i + 0.5) * step;
  const graphic = svg("svg", { viewBox: "0 0 320 154", "aria-hidden": "true" });
  for (let i = 0; i < 5; i++) {
    const yy = y(min + ((max - min) * i) / 4);
    graphic.append(
      svg("line", { x1: 3, y1: yy, x2: 317, y2: yy, stroke: "var(--edge)" }),
    );
  }
  if (style === "line") {
    graphic.append(
      svg("polyline", {
        points: points.map((v, i) => x(i) + "," + y(v)).join(" "),
        fill: "none",
        stroke: accent,
        "stroke-linejoin": "round",
        "stroke-width": 2.5,
      }),
    );
  }
  items.forEach((item, i) => {
    const mark =
      style === "line"
        ? svg("circle", { cx: x(i), cy: y(item.value), r: 3, fill: accent })
        : svg("rect", {
            x: x(i) - step * 0.34,
            width: step * 0.68,
            y: Math.min(y(item.value), y(0)),
            height: Math.abs(y(item.value) - y(0)),
            rx: Math.min(4, step / 4),
            fill: accent,
          });
    const title = svg("title", {});
    title.textContent = item.title + " · " + item.value.toLocaleString();
    mark.append(title);
    graphic.append(mark);
  });
  const scale = node("div", "spread");
  scale.append(
    node("small", "", items[0].title),
    node("small", "", items.at(-1).title),
  );
  const data = node("details");
  data.open = items.length <= 4;
  data.append(node("summary", "", tableLabel), table(items));
  container.append(graphic, scale, data);
}

function table(items) {
  const table = node("table");
  for (const item of items) {
    const row = node("tr"),
      title = node("th", "", item.title);
    title.scope = "row";
    row.append(
      title,
      node(
        "td",
        "",
        item.value?.toLocaleString() ??
          item.badge ??
          item.subtitle ??
          item.detail ??
          "",
      ),
    );
    table.append(row);
  }
  return table;
}

function form(parent, block, ask, lang) {
  const values = Object.create(null),
    inputs = node("div", "pad"),
    result = node("div");
  result.setAttribute("aria-live", "polite");
  const submit =
    block.ask && ask
      ? button(
          block.label || lang.ask,
          () => {
            ask(
              block.ask +
                "\n" +
                block.fields
                  .map((f) => f.label + " = " + values[f.key])
                  .join("\n"),
            );
          },
          "action",
        )
      : null;
  function update() {
    result.replaceChildren();
    if (submit) submit.disabled = false;
    try {
      if (block.type === "mini_app") {
        const items = compute(block.program, values, true);
        if (items.every((item) => item.x !== undefined)) {
          const frame = node("div", "view");
          for (const item of items) {
            const box = node("div", "shape", item.title);
            Object.assign(box.style, {
              left: item.x + "%",
              top: item.y + "%",
              width: item.width + "%",
              height: item.height + "%",
            });
            frame.append(box);
          }
          result.append(frame, table(items));
        } else chart(result, items, block.style, lang.data);
      } else if (block.formula) {
        result.append(
          node("output", "", compute(block.formula, values).toLocaleString()),
        );
      }
    } catch {
      if (submit) submit.disabled = true;
      result.append(node("p", "", block.fallback));
    }
  }
  for (const field of block.fields) {
    const wrap = node("label"),
      line = node("div", "spread"),
      value = node("strong", "", field.value);
    values[field.key] = field.value;
    line.append(node("span", "", field.label), value);
    const input = node("input");
    Object.assign(input, {
      type: "range",
      min: field.min,
      max: field.max,
      step: field.step,
      value: field.value,
    });
    input.setAttribute("aria-label", field.label);
    input.oninput = () => {
      values[field.key] = input.valueAsNumber;
      value.textContent = input.value;
      update();
    };
    wrap.append(line, input);
    inputs.append(wrap);
  }
  inputs.append(result);
  if (submit) inputs.append(submit);
  parent.append(inputs);
  update();
}

function locations(host, items, select, style, lang) {
  const box = node("div", "location");
  box.setAttribute("aria-label", lang.map);
  const insets = () => ({
    top: 42,
    left: 38,
    right: 38,
    bottom: box.clientWidth < 400 ? 70 : 54,
  });
  host.append(box);
  let map,
    resize,
    pins = [];
  const clean = () => {
    resize?.disconnect();
    map?.remove();
    map = null;
    box.remove();
  };
  try {
    const url = new URL(
      style || "https://tiles.openfreemap.org/styles/positron",
    );
    if (url.protocol !== "https:" || url.username || url.password)
      throw Error("Map source");
    prepareMaps();
    map = new maplibregl.Map({
      container: box,
      style: url.href,
      center: [items[0].lon, items[0].lat],
      zoom: 14,
      attributionControl: { compact: false },
      cooperativeGestures: true,
      renderWorldCopies: false,
    });
    const bounds = new maplibregl.LngLatBounds();
    items.forEach((item, i) => {
      const point = [item.lon, item.lat];
      bounds.extend(point);
      const pin = button(
        String(i + 1),
        () => select(i, true),
        "pin",
        item.title,
      );
      pins.push(pin);
      new maplibregl.Marker({ element: pin }).setLngLat(point).addTo(map);
    });
    map.fitBounds(bounds, {
      padding: insets(),
      maxZoom: 15,
      duration: 0,
    });
    map.addControl(new maplibregl.NavigationControl({ showCompass: false }));
    map.once("error", () => {
      if (!map || map.getStyle()?.layers?.length) return;
      clean();
      const warning = node("p", "pad", lang.unavailable);
      warning.setAttribute("role", "status");
      host.querySelector("header").after(warning);
      host.querySelector("[data-zoom]")?.remove();
    });
    resize = new ResizeObserver(() => map?.resize());
    resize.observe(box);
  } catch {
    clean();
  }
  return {
    clean,
    box,
    choose(i, move) {
      pins.forEach((p, n) => p.setAttribute("aria-pressed", String(n === i)));
      if (!move || !map) return;
      // Preserve the fitted overview until a pan or zoom hides the selection.
      // Allow a pixel for projection rounding at the padded bounds.
      const center = [items[i].lon, items[i].lat];
      const { x, y } = map.project(center);
      const { left, top, right, bottom } = insets();
      if (
        x < left - 1 || x > box.clientWidth - right + 1 ||
        y < top - 1 || y > box.clientHeight - bottom + 1
      ) map.easeTo({ center, duration: 0 });
    },
  };
}

const labels = {
  it: {
    ask: "Chiedi",
    close: "Chiudi",
    next: "Successivo",
    previous: "Precedente",
    expand: "Espandi mappa",
    data: "Dati",
    map: "Mappa",
    sort: "Ordina per valore",
    checked: "Dati del",
    saved: "Risultato salvato",
    refresh: "Aggiorna",
    search: "Filtra risultati",
    unavailable: "Mappa non disponibile",
    more: "Dettagli",
    confirm: "Invia in chat",
    cancel: "Annulla",
  },
  en: {
    ask: "Ask",
    close: "Close",
    next: "Next",
    previous: "Previous",
    expand: "Expand map",
    data: "Data",
    map: "Map",
    sort: "Sort by value",
    checked: "As of",
    saved: "Saved result",
    refresh: "Refresh",
    search: "Filter results",
    unavailable: "Map unavailable",
    more: "Details",
    confirm: "Send to chat",
    cancel: "Cancel",
  },
};

export function mountResponse(element, value, options = {}) {
  const block = validateBlock(value, options);
  const root = element.shadowRoot || element.attachShadow({ mode: "open" });
  root.replaceChildren();
  if (!block) {
    if (typeof value?.fallback === "string")
      root.append(node("p", "", value.fallback.slice(0, 2048)));
    return () => root.replaceChildren();
  }
  const lang = /^it/i.test(document.documentElement.lang || navigator.language)
    ? labels.it
    : labels.en;
  const article = node("article"),
    style = node("style"),
    header = node("header"),
    theme = options.theme || {};
  const rules = css + (block.type === "places" ? mapCss : "");
  if (
    "adoptedStyleSheets" in root &&
    typeof CSSStyleSheet.prototype.replaceSync === "function"
  ) {
    const sheet = new CSSStyleSheet();
    sheet.replaceSync(rules);
    root.adoptedStyleSheets = [sheet];
  } else {
    style.textContent = rules;
    root.append(style);
  }
  root.append(article);
  const colors = {
    paper: theme.background || "#fff",
    ink: theme.color || "#17191f",
    edge: theme.border || "#e3e5ea",
    muted: theme.muted || "#585e68",
    accent: theme.accent || "#18604a",
  };
  for (const [key, color] of Object.entries(colors))
    article.style.setProperty("--" + key, color);
  header.append(node("h3", "", block.title));
  article.append(header);
  let destroyed = false,
    map,
    observer;
  let lastAsk,
    lastTime = 0;
  const ask = options.onAsk
    ? (message) => {
        const now = Date.now();
        if (destroyed || (message === lastAsk && now - lastTime < 800)) return;
        lastAsk = message;
        lastTime = now;
        options.onAsk(message);
      }
    : null;
  const dispose = () => {
    destroyed = true;
    observer?.disconnect();
    map?.clean();
    root.replaceChildren();
  };
  if (block.checkedAt || block.refreshAsk) {
    const status = node("div", "snapshot spread");
    if (block.checkedAt) {
      const time = node(
        "time",
        "",
        lang.checked +
          " " +
          new Date(block.checkedAt).toLocaleString(
            lang === labels.it ? "it" : "en",
            { dateStyle: "medium", timeStyle: "short" },
          ),
      );
      time.dateTime = block.checkedAt;
      status.append(time);
    } else status.append(node("span", "", lang.saved));
    if (ask && block.refreshAsk)
      status.append(button(lang.refresh, () => ask(block.refreshAsk)));
    article.append(status);
  }
  if (block.fields) {
    form(article, block, ask, lang);
    return dispose;
  }
  const { items } = block;
  if (block.type === "chart" || block.type === "table") {
    const pad = node("div", "pad");
    if (block.type === "chart") chart(pad, items, block.style, lang.data);
    else {
      const rows = table(items);
      if (items.length > 1) {
        addFilter(pad, rows, lang);
        const original = Array.from(rows.children);
        let direction = 0;
        const sort = button(
          lang.sort,
          () => {
            direction = direction === 0 ? 1 : direction === 1 ? -1 : 0;
            const order = items.map((_, i) => i);
            if (direction)
              order.sort((a, b) => {
                const x = items[a].value,
                  y = items[b].value;
                return (
                  direction *
                  (typeof x === "number" && typeof y === "number"
                    ? x - y
                    : original[a].lastChild.textContent.localeCompare(
                        original[b].lastChild.textContent,
                        undefined,
                        { numeric: true },
                      ))
                );
              });
            rows.append(...order.map((i) => original[i]));
            sort.textContent =
              lang.sort + (direction ? (direction === 1 ? " ↑" : " ↓") : "");
          },
          "sort",
        );
        pad.append(sort);
      }
      pad.append(rows);
    }
    article.append(pad);
  } else {
    const rail = ["carousel", "places", "gallery"].includes(block.type);
    const list = node("div", rail ? "rail" : "list"),
      buttons = node("div", "controls");
    let active = -1;
    header.append(buttons);
    function select(index, move = false) {
      if (destroyed || !rail || !list.children[index]) return;
      if (active !== index) {
        list.children[active]?.classList.remove("active");
        list.children[index].classList.add("active");
        map?.choose(index, active !== -1);
        active = index;
      }
      if (move)
        list.scrollTo({
          left: list.children[index].offsetLeft - list.children[0].offsetLeft,
          behavior: "instant",
        });
      prev.disabled = index === 0;
      next.disabled = index === items.length - 1;
    }
    const prev = button("‹", () => select(active - 1, true), "", lang.previous);
    const next = button("›", () => select(active + 1, true), "", lang.next);
    if (block.type === "places" && options.mapStyle !== false) {
      const startMap = () => {
        if (destroyed) return;
        map = locations(article, items, select, options.mapStyle, lang);
        if (map.box.isConnected) header.after(map.box);
        if (active >= 0) map.choose(active, active !== 0);
        if (map.box.isConnected) {
          const zoom = button(
            "⛶",
            () => {
              const toggle = () => {
                map.box.style.height = map.box.style.height ? "" : "480px";
              };
              if (!article.requestFullscreen || !document.fullscreenEnabled)
                return toggle();
              const op = document.fullscreenElement
                ? document.exitFullscreen()
                : article.requestFullscreen();
              op.catch(toggle);
            },
            "",
            lang.expand,
          );
          zoom.dataset.zoom = "1";
          buttons.prepend(zoom);
        }
      };
      if (typeof IntersectionObserver === "function") {
        observer = new IntersectionObserver(
          ([entry]) => {
            if (!entry?.isIntersecting) return;
            observer.disconnect();
            startMap();
          },
          { rootMargin: "200px" },
        );
        observer.observe(article);
      } else startMap();
    }
    if (rail && items.length > 1) buttons.append(prev, next);
    if (!rail && items.length > 5) {
      const holder = node("div", "pad");
      addFilter(holder, list, lang);
      article.append(holder);
    }
    for (const [i, item] of items.entries()) {
      const row = node("section", rail ? "item" : "item row");
      if (item.color) {
        const swatch = node("span", "swatch");
        swatch.style.backgroundColor = item.color;
        swatch.setAttribute("role", "img");
        swatch.setAttribute("aria-label", item.color);
        row.append(swatch);
      }
      const src =
        item.imageId &&
        Object.hasOwn(options.images || {}, item.imageId) &&
        options.images[item.imageId];
      if (
        typeof src === "string" &&
        /^(?:https:\/\/|blob:|data:image\/(?:png|jpe?g|webp|gif);base64,)/i.test(
          src,
        )
      ) {
        const image = node("img", rail ? "cover" : "thumb");
        Object.assign(image, {
          src,
          loading: "lazy",
          alt: item.title,
          referrerPolicy: "no-referrer",
          onerror: () => image.remove(),
        });
        if (rail && typeof HTMLDialogElement !== "undefined") {
          const dialog = node("dialog", "photo");
          const close = button("×", () => dialog.close(), "close", lang.close);
          dialog.append(close);
          const preview = button(
            "",
            () => {
              const large = node("img");
              large.src = src;
              large.alt = item.title;
              large.referrerPolicy = "no-referrer";
              dialog.replaceChildren(close, large, node("p", "", item.title));
              dialog.showModal();
            },
            "preview",
            item.title,
          );
          preview.append(image);
          row.append(preview, dialog);
        } else row.append(image);
      }
      const body = node("div"),
        title = node("div", "spread");
      title.append(node("h4", "", item.title));
      if (item.badge || item.value != null)
        title.append(
          node("b", "badge", item.badge || item.value.toLocaleString()),
        );
      body.append(title);
      if (item.subtitle) body.append(node("p", "", item.subtitle));
      if (item.detail?.length > 160) {
        const details = node("details");
        details.append(
          node("summary", "", lang.more),
          node("p", "", item.detail),
        );
        body.append(details);
      } else if (item.detail) body.append(node("p", "", item.detail));
      row.append(body);
      if (ask && item.ask) {
        const follow = button(
          item.label || lang.ask,
          () => ask(item.ask),
          "action",
          item.ask,
        );
        follow.title = item.ask;
        (rail ? row : body).append(follow);
      }
      if (rail) row.addEventListener("focusin", () => select(i));
      list.append(row);
    }
    article.append(list);
    if (rail) {
      select(0);
      list.onscroll = () => {
        if (list.scrollWidth <= list.clientWidth) return;
        if (list.scrollLeft + list.clientWidth >= list.scrollWidth - 1)
          return select(items.length - 1);
        const stride =
          list.children[1]?.offsetLeft - list.children[0]?.offsetLeft;
        if (stride > 0) select(Math.round(list.scrollLeft / stride));
      };
    }
  }
  if (ask && block.ask) {
    const footer = node("div", "pad");
    footer.append(
      button(
        block.label || lang.ask,
        () => ask(block.ask),
        "action",
        block.ask,
      ),
    );
    article.append(footer);
  }
  return dispose;
}
