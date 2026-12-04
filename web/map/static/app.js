// Forecast map: MapLibre basemap + a deck.gl H3 layer of the newest forecast (/api/forecast, see server.py).
"use strict";

// Log-spaced breaks: most cells are far below 1%, a few are above 30%.
const BREAKS = [0.001, 0.003, 0.01, 0.03, 0.1, 0.3];
// One-hue sequential ramp (blue 100, 250, 350, 450, 550, 650, 700), light = unlikely.
const RAMP = ["#cce3fd", "#84b9f3", "#519ced", "#257de0", "#1b64be", "#0f4a96", "#0e3d7e"];
const LABELS = ["< 0.1%", "0.1–0.3%", "0.3–1%", "1–3%", "3–10%", "10–30%", "≥ 30%"];
const RGB = RAMP.map((hex) => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16)));

const state = { data: null, target: "p_any", horizon: 0 };

function bin(p) {
  let i = 0;
  while (i < BREAKS.length && p >= BREAKS[i]) i += 1;
  return i;
}

function fill(p) {
  const i = bin(p);
  return [...RGB[i], i === 0 ? 90 : 215]; // the near-zero class recedes toward the basemap
}

function pct(p) {
  if (p < 0.0001) return "< 0.01%";
  return `${(p * 100).toFixed(p < 0.01 ? 2 : 1)}%`;
}

const map = new maplibregl.Map({
  container: "map",
  style: "https://basemaps.cartocdn.com/gl/positron-gl-style/style.json",
  center: [31.2, 48.6],
  zoom: 5.3,
  minZoom: 4,
  maxZoom: 11,
  attributionControl: { compact: true },
});
map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-right");

const overlay = new deck.MapboxOverlay({ interleaved: false, layers: [] });
map.addControl(overlay);

function values() {
  return state.data[state.target][state.horizon];
}

function render() {
  const { data, target, horizon } = state;
  const p = values();
  overlay.setProps({
    layers: [
      new deck.H3HexagonLayer({
        id: "forecast",
        data: data.index,
        getHexagon: (i) => data.cells[i],
        getFillColor: (i) => fill(p[i]),
        stroked: false,
        extruded: false,
        pickable: true,
        autoHighlight: true,
        highlightColor: [255, 255, 255, 120],
        updateTriggers: { getFillColor: [target, horizon] },
        onHover: hover,
      }),
    ],
  });
  document.getElementById("day").textContent = data.target_dates[horizon];
  document.getElementById("expected").textContent = Math.round(p.reduce((a, b) => a + b, 0)).toString();
  renderTop(p);
}

function hover({ object, x, y }) {
  const tip = document.getElementById("tooltip");
  if (object === undefined || object === null) {
    tip.hidden = true;
    return;
  }
  const i = object;
  const day = state.data.target_dates[state.horizon];
  const [lat, lon] = h3.cellToLatLng(state.data.cells[i]);
  tip.innerHTML = "";
  const lines = [
    [`Cell ${state.data.cells[i]}`, `(${lat.toFixed(2)}, ${lon.toFixed(2)})`],
    [`${day}, any detection:`, pct(state.data.p_any[state.horizon][i])],
    [`${day}, above pre-war norm:`, pct(state.data.p_excess[state.horizon][i])],
  ];
  for (const [label, value] of lines) {
    const row = document.createElement("div");
    row.append(`${label} `);
    const b = document.createElement("b");
    b.textContent = value;
    row.append(b);
    tip.append(row);
  }
  tip.style.left = `${x + 14}px`;
  tip.style.top = `${y + 14}px`;
  tip.hidden = false;
}

function renderTop(p) {
  const top = state.data.index.slice().sort((a, b) => p[b] - p[a]).slice(0, 20);
  const body = document.querySelector("#top tbody");
  body.replaceChildren();
  top.forEach((i, rank) => {
    const [lat, lon] = h3.cellToLatLng(state.data.cells[i]);
    const tr = document.createElement("tr");
    for (const text of [rank + 1, state.data.cells[i], `${lat.toFixed(2)}, ${lon.toFixed(2)}`, pct(p[i])]) {
      const td = document.createElement("td");
      td.textContent = String(text);
      tr.append(td);
    }
    tr.addEventListener("click", () => map.flyTo({ center: [lon, lat], zoom: 8 }));
    body.append(tr);
  });
}

function buildControls() {
  const horizon = document.getElementById("horizon");
  state.data.target_dates.forEach((day, h) => {
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = `+${h + 1} · ${day.slice(5)}`;
    button.title = `Target day ${day} (horizon ${h + 1})`;
    button.setAttribute("aria-pressed", String(h === state.horizon));
    button.addEventListener("click", () => {
      state.horizon = h;
      press(horizon, button);
      render();
    });
    horizon.append(button);
  });
  const target = document.getElementById("target");
  for (const button of target.querySelectorAll("button")) {
    button.addEventListener("click", () => {
      state.target = button.dataset.target;
      press(target, button);
      render();
    });
  }
  const legend = document.getElementById("legend");
  RAMP.forEach((color, i) => {
    const swatch = document.createElement("i");
    swatch.style.background = color;
    swatch.style.opacity = i === 0 ? "0.45" : "1";
    const label = document.createElement("span");
    label.textContent = LABELS[i];
    legend.append(swatch, label);
  });
}

function press(group, active) {
  for (const button of group.querySelectorAll("button")) button.setAttribute("aria-pressed", String(button === active));
}

function fail(message) {
  const box = document.getElementById("error");
  box.textContent = message;
  box.hidden = false;
}

async function load() {
  const response = await fetch("/api/forecast", { credentials: "same-origin" });
  if (!response.ok) throw new Error(`forecast not available (HTTP ${response.status})`);
  const data = await response.json();
  data.index = data.cells.map((_, i) => i);
  state.data = data;
  document.getElementById("issued").textContent = data.forecast_date;
  document.getElementById("models").textContent = `${data.models.length} champion models, trained on snapshot ${data.snapshot}`;
  buildControls();
  render();
}

load().catch((error) => fail(`Could not load the forecast: ${error.message}`));
