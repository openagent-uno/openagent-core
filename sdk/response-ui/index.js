import spec from "../../packages/runtime/src/openagent_core/prompts/response_ui.json";

const label = (s, max = 1024) =>
  typeof s === "string" && s.trim() && !s.includes("\0") && s.length <= max;
const number = (n) => Number.isFinite(n) && Math.abs(n) <= 1e15;
const allowed = (type, options) =>
  !options.disabled?.includes(type) &&
  !options.disabled?.includes("ui") &&
  !options.disabled?.includes("ui_block") &&
  (type !== "mini_app" || options.allowMiniApps !== false);
const labels = (record, names) =>
  Object.fromEntries(
    names.filter((n) => label(record[n])).map((n) => [n, record[n]]),
  );

export function responseInstructions(options = {}) {
  const enabled = spec.types.filter((type) => allowed(type, options));
  return enabled.length
    ? [
        spec.instructions,
        ...(enabled.includes("mini_app") ? [spec.mini] : []),
        "Only these types are enabled: " + enabled.join(", ") + ".",
      ].join("\n")
    : "";
}

const entityText = (value, limit) =>
  label(value, limit) && value === value.trim() &&
  !/[\x00-\x1f\x7f-\x9f\ud800-\udfff\u2028\u2029]/u.test(value);

function entityReference(value) {
  if (!value || typeof value !== "object" || Array.isArray(value) ||
      Object.keys(value).some(key => !["kind", "id", "params"].includes(key))) return null;
  const { kind, id, params = {} } = value;
  if (typeof kind !== "string" || !/^[a-z][a-z0-9_]{0,47}$/.test(kind) ||
      !entityText(id, 256) || /^(?:[/\\]|[a-z][a-z0-9+.\-]*:\/\/|(?:javascript|data|file):)/i.test(id))
    return null;
  if (!params || typeof params !== "object" || Array.isArray(params)) return null;
  const entries = Object.entries(params);
  if (entries.length > 8 || entries.some(([key, text]) =>
      !/^[a-zA-Z][a-zA-Z0-9_]{0,31}$/.test(key) ||
      ["constructor", "prototype"].includes(key) || !entityText(text, 160))) return null;
  return entries.length ? { kind, id, params: Object.fromEntries(entries) } : { kind, id };
}

export function validateBlock(value, options = {}) {
  if (
    value?.version !== 1 ||
    !spec.types.includes(value.type) ||
    !allowed(value.type, options) ||
    !label(value.title, 160) ||
    !label(value.fallback, 2048) ||
    /[\x01-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]/.test(value.fallback)
  )
    return null;
  const { type, title, fallback } = value;
  const out = {
    version: 1,
    type,
    title,
    fallback,
    ...labels(value, ["label", "ask", "refreshAsk"]),
  };
  if (typeof value.checkedAt === "string" && value.checkedAt.length === 20) {
    const date = new Date(value.checkedAt);
    if (
      Number.isFinite(date.valueOf()) &&
      date.toISOString().replace(".000Z", "Z") === value.checkedAt
    )
      out.checkedAt = value.checkedAt;
  }
  if (["bar", "line"].includes(value.style)) out.style = value.style;
  if (type === "form" || type === "mini_app") {
    if (
      !Array.isArray(value.fields) ||
      !value.fields.length ||
      value.fields.length > 12
    )
      return null;
    const keys = new Set();
    out.fields = [];
    for (const field of value.fields) {
      if (!field || !label(field.label, 80)) return null;
      const { key, min, max, step, value: v } = field;
      if (
        typeof key !== "string" ||
        !/^[a-zA-Z][a-zA-Z0-9_]{0,31}$/.test(key) ||
        keys.has(key) ||
        ["constructor", "prototype"].includes(key) ||
        ![min, max, step, v].every(number) ||
        step <= 0 ||
        min > v ||
        max < v
      )
        return null;
      keys.add(key);
      out.fields.push({ key, label: field.label, min, max, step, value: v });
    }
    if (type === "mini_app") {
      if (!label(value.program, 4096)) return null;
      out.program = value.program;
    } else if (label(value.formula, 256)) out.formula = value.formula;
  } else {
    if (
      !Array.isArray(value.items) ||
      !value.items.length ||
      value.items.length > 40
    )
      return null;
    out.items = [];
    for (const item of value.items) {
      if (!label(item?.title, 160)) return null;
      const safe = labels(item, [
        "title",
        "subtitle",
        "detail",
        "badge",
        "imageId",
        "ask",
        "label",
      ]);
      if (type === "list" && Object.prototype.hasOwnProperty.call(item, "entity")) {
        delete safe.ask;
        delete safe.label;
        const entity = entityReference(item.entity);
        if (entity && !options.disabled?.includes("entity")) safe.entity = entity;
      }
      if (
        options.disabled?.includes("image") ||
        !/^[\w-]{1,128}$/.test(safe.imageId || "")
      )
        delete safe.imageId;
      if (typeof item.color === "string" && /^#[0-9a-f]{6}$/i.test(item.color))
        safe.color = item.color;
      if (number(item.value)) safe.value = item.value;
      if (type === "chart" && !number(item.value)) return null;
      if (type === "places") {
        if (
          !number(item.lat) ||
          !number(item.lon) ||
          Math.abs(item.lat) > 90 ||
          Math.abs(item.lon) > 180
        )
          return null;
        safe.lat = item.lat;
        safe.lon = item.lon;
      }
      out.items.push(safe);
    }
  }
  return encodeURIComponent(JSON.stringify(out)).replace(/%[0-9A-F]{2}/g, "x")
    .length <= 32768
    ? out
    : null;
}

export function responseParts(parts, options = {}) {
  return orderedResponseParts(parts, [], options);
}

// A renderer receives IDs only: the host re-authorizes the bytes. A claim
// about a URL, filename or path in model output is never a download grant.
export function orderedResponseParts(parts, allowedIds, options = {}) {
  const available = new Set(allowedIds);
  const seen = new Set();
  if (!Array.isArray(parts)) return [];
  const result = [];
  function text(s) {
    if (!s) return;
    const previous = result[result.length - 1];
    if (previous?.kind === "text") previous.text += s;
    else result.push({ kind: "text", text: s });
  }
  for (const part of parts.slice(0, 512)) {
    if (part?.kind === "text" && typeof part.text === "string") text(part.text);
    if (part?.kind === "attachment") {
      const id = part.attachment?.artifact_id;
      const type = part.attachment?.type || part.attachment?.kind || "file";
      if (
        typeof id === "string" &&
        id &&
        available.has(id) &&
        !seen.has(id) &&
        !options.disabled?.includes(type) &&
        !(type === "voice" && options.disabled?.includes("audio"))
      ) {
        seen.add(id);
        result.push({ kind: "attachment", id });
      }
    }
    if (part?.kind !== "ui_block") continue;
    const block = validateBlock(part.block, options);
    if (block) result.push({ kind: "ui_block", block });
    else if (label(part.block?.fallback, 2048)) text(part.block.fallback);
  }
  return result;
}

export function parseResponse(text, options = {}) {
  const fence = String.fromCharCode(96).repeat(3),
    prefix = fence + "oa-ui";
  const raw = [];
  let pos = 0,
    count = 0;
  while (pos < text.length) {
    const start = text.indexOf(prefix, pos);
    raw.push({
      kind: "text",
      text: text.slice(pos, start < 0 ? undefined : start),
    });
    if (start < 0) break;
    const index = start + prefix.length;
    const end = text.indexOf(fence, index);
    if (end < 0) break;
    pos = end + fence.length;
    if (++count > 6 || end - index > 32768) continue;
    try {
      raw.push({ kind: "ui_block", block: JSON.parse(text.slice(index, end)) });
    } catch {
      /* Preserve the surrounding answer if a view is malformed. */
    }
  }
  const parts = responseParts(raw, options);
  return {
    parts,
    text: parts
      .map((p) => (p.kind === "text" ? p.text : p.block.fallback))
      .join("")
      .trim(),
  };
}
