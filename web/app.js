const element = (id) => document.getElementById(id);
const countrySelect = element("country");
const countryNames = new Intl.DisplayNames(["ja"], { type: "region" });
const collator = new Intl.Collator("ja");
const dateFormat = new Intl.DateTimeFormat("sv-SE", {
  dateStyle: "short", timeStyle: "short", timeZone: "UTC",
});
const timeFormat = new Intl.DateTimeFormat("sv-SE", { timeStyle: "short", timeZone: "UTC" });
const numbers = new Intl.NumberFormat("ja-JP");
const STALE_MS = 45 * 60 * 1000;
let snapshot = null;
let update = null;
let coverage = new Set();
let selected = "JP";
let redrawMap = () => {};

function moment(value) {
  const date = new Date(value);
  return Number.isFinite(date.valueOf()) ? date : null;
}

function formatDate(value) {
  const date = moment(value);
  return date ? `${dateFormat.format(date)} UTC` : "—";
}

function formatWindow(start, end) {
  if (start.slice(0, 10) !== end.slice(0, 10)) {
    return `${formatDate(start)} – ${formatDate(end)}`;
  }
  return `${dateFormat.format(moment(start))} – ${timeFormat.format(moment(end))} UTC`;
}

function nameOf(code) {
  return countryNames.of(code);
}

function countryCount(code) {
  return snapshot?.countries[code]?.unique_article_count ?? (snapshot && coverage.has(code) ? 0 : null);
}

function countLabel(count) {
  return count === null ? "データなし" : `${numbers.format(count)} 件`;
}

function badges() {
  const labels = [];
  if (!snapshot) labels.push(["データなし", ""]);
  if (snapshot?.status === "sample") labels.push(["サンプルデータ", "sample"]);
  const windowEnd = moment(snapshot?.window_end_utc);
  if (snapshot?.status === "ok" && windowEnd && Date.now() - windowEnd > STALE_MS) {
    labels.push(["古いデータ", "stale"]);
  }
  if (update?.status === "error") {
    labels.push([`取得失敗 · ${formatDate(update.checked_at_utc)}`, "error"]);
  }
  if (!labels.length) labels.push(["データ取得済み", "ok"]);
  const status = element("status");
  const labelText = labels.map(([label]) => label).join(", ");
  if (status.dataset.labels === labelText) return;
  status.dataset.labels = labelText;
  status.replaceChildren(...labels.map(([label, style]) => {
    const span = document.createElement("span");
    span.className = `badge ${style}`;
    span.textContent = label;
    return span;
  }));
}

function renderSummary() {
  if (snapshot) {
    element("window").textContent = formatWindow(snapshot.window_start_utc, snapshot.window_end_utc);
    element("retrieved").textContent = snapshot.status === "sample" ? "—（サンプル）" : formatDate(snapshot.generated_at_utc);
    element("regions").textContent = `${numbers.format(Object.keys(snapshot.countries).length)} か国・地域`;
  }
  badges();
}

function validLink(value) {
  try {
    const url = new URL(value);
    return ["https:", "http:"].includes(url.protocol) && !url.username && !url.password ? url : null;
  } catch {
    return null;
  }
}

function renderCountry() {
  const count = countryCount(selected);
  element("country-summary").textContent = countLabel(count);
  const items = [];
  for (const link of snapshot?.countries[selected]?.article_links ?? []) {
    const url = validLink(link.source_url);
    if (!url) continue;
    const row = document.createElement("li");
    const anchor = document.createElement("a");
    anchor.href = url.href;
    anchor.target = "_blank";
    anchor.rel = "noopener noreferrer";
    anchor.textContent = url.hostname + (url.pathname === "/" ? "" : url.pathname);
    anchor.title = url.href;
    anchor.setAttribute("aria-label", `元記事を開く · ${url.hostname}${url.pathname}`);
    const date = document.createElement("time");
    date.dateTime = link.observed_at_utc;
    date.textContent = `観測 ${formatDate(link.observed_at_utc)}`;
    row.append(anchor, date);
    items.push(row);
  }
  element("articles").replaceChildren(...items);
  const note = element("article-note");
  if (!snapshot) note.textContent = "集計結果が届くと記事を表示します。";
  else if (count === null) note.textContent = "この地域は現在の国コード対応に含まれていません。";
  else if (count === 0) note.textContent = "表示中の期間に言及を検出しませんでした。";
  else if (!items.length) note.textContent = "表示できる記事リンクがありません。";
  else if (snapshot.status === "sample") note.textContent = "例示用リンクです。";
  else note.textContent = `対象期間の元記事を ${items.length} 件表示`;
}

function selectCountry(code) {
  selected = code;
  countrySelect.value = code;
  renderCountry();
  redrawMap();
}

function setupSelect(codes) {
  const names = [...codes].map((code) => [code, nameOf(code)]);
  names.sort((a, b) => collator.compare(a[1], b[1]));
  countrySelect.replaceChildren(...names.map(([code, name]) => new Option(name, code)));
  countrySelect.disabled = false;
  countrySelect.addEventListener("change", () => selectCountry(countrySelect.value));
  selectCountry(codes.has(selected) ? selected : names[0][0]);
}

function fillClass(count) {
  if (count === null) return "missing";
  if (count === 0) return "zero";
  if (count < 10) return "some";
  if (count < 50) return "more";
  if (count < 200) return "many";
  return "most";
}

function setupMap(geography) {
  const canvas = element("world-map");
  const surface = element("map-surface");
  const tooltip = element("tooltip");
  const ctx = canvas.getContext("2d");
  const { width, height } = geography;
  const outline = new Path2D(geography.outline);
  const graticule = new Path2D(geography.graticule);
  const style = getComputedStyle(document.documentElement);
  const colors = Object.fromEntries(
    ["missing", "zero", "some", "more", "many", "most"].map((key) => [key, style.getPropertyValue(`--${key}`).trim()]),
  );
  const shapes = geography.shapes.map(({ code, path, point }) => {
    if (path) return { code, shape: new Path2D(path) };
    const shape = new Path2D();
    shape.arc(...point, 2.8, 0, Math.PI * 2);
    return { code, shape, point };
  });
  let hovered = null;

  function paint() {
    ctx.setTransform(canvas.width / width, 0, 0, canvas.height / height, 0, 0);
    ctx.clearRect(0, 0, width, height);
    ctx.strokeStyle = "#2b465b";
    ctx.lineWidth = 1;
    ctx.stroke(outline);
    ctx.lineWidth = .65;
    ctx.strokeStyle = "#263f55";
    ctx.stroke(graticule);

    ctx.lineJoin = "round";
    for (const { shape, code } of shapes) {
      ctx.fillStyle = colors[fillClass(code ? countryCount(code) : null)];
      ctx.fill(shape, "evenodd");
      ctx.strokeStyle = "#122230";
      ctx.lineWidth = .7;
      ctx.stroke(shape);
    }
    for (const code of [hovered, selected]) {
      if (!code) continue;
      ctx.strokeStyle = code === selected ? "#ffe0be" : "#e2eaf4";
      ctx.lineWidth = code === selected ? 1.6 : 1.2;
      for (const record of shapes) {
        if (record.code === code) ctx.stroke(record.shape);
      }
    }
  }

  function countryAt(event) {
    const bounds = canvas.getBoundingClientRect();
    const x = (event.clientX - bounds.left) * width / bounds.width;
    const y = (event.clientY - bounds.top) * height / bounds.height;
    ctx.save();
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    const hit = shapes.findLast(({ code, point, shape }) => code && (
      point ? Math.hypot(x - point[0], y - point[1]) <= 5 : ctx.isPointInPath(shape, x, y, "evenodd")
    ));
    ctx.restore();
    return hit?.code ?? null;
  }

  canvas.addEventListener("pointermove", (event) => {
    const code = countryAt(event);
    if (code !== hovered) {
      hovered = code;
      canvas.style.cursor = code ? "pointer" : "default";
      paint();
    }
    tooltip.hidden = !code;
    if (!code) return;
    tooltip.textContent = `${nameOf(code)} · ${countLabel(countryCount(code))}`;
    const bounds = surface.getBoundingClientRect();
    const edge = Math.min(tooltip.offsetWidth / 2 + 6, bounds.width / 2);
    tooltip.style.left = `${Math.min(bounds.width - edge, Math.max(edge, event.clientX - bounds.left))}px`;
    tooltip.style.top = `${Math.max(tooltip.offsetHeight + 8, event.clientY - bounds.top)}px`;
  });
  canvas.addEventListener("pointerleave", () => {
    hovered = null;
    tooltip.hidden = true;
    paint();
  });
  canvas.addEventListener("click", (event) => {
    const code = countryAt(event);
    if (code) selectCountry(code);
  });

  new ResizeObserver(() => {
    const bounds = canvas.getBoundingClientRect();
    canvas.width = Math.round(bounds.width * window.devicePixelRatio);
    canvas.height = Math.round(bounds.height * window.devicePixelRatio);
    paint();
  }).observe(canvas);
  redrawMap = paint;
}

async function readJson(path) {
  try {
    const response = await fetch(path, { cache: "no-cache" });
    return response.ok ? await response.json() : null;
  } catch {
    return null;
  }
}

function isSnapshot(data) {
  return data?.schema_version === 1 && ["ok", "sample"].includes(data.status)
    && Boolean(data.countries) && moment(data.generated_at_utc)
    && moment(data.window_start_utc) && moment(data.window_end_utc);
}

const [geography, data, health] = await Promise.all([
  readJson("./map.json"), readJson("./snapshot.json"), readJson("./status.json"),
]);
snapshot = isSnapshot(data) ? data : null;
update = health?.schema_version === 1 ? health : null;
renderSummary();
if (geography) {
  coverage = new Set(geography.coveredCodes);
  setupMap(geography);
  setupSelect(new Set(geography.shapes.map(({ code }) => code).filter(Boolean)));
} else {
  element("map-error").hidden = false;
  const codes = new Set(Object.keys(snapshot?.countries ?? {}));
  if (codes.size) {
    coverage = codes;
    setupSelect(codes);
  } else {
    countrySelect.replaceChildren(new Option("データなし"));
    renderCountry();
  }
}
setInterval(badges, 60_000);
