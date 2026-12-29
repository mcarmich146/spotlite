"use strict";

// Advanced mosaics are separate from the existing quick L1B workflow. Nothing in
// this workspace may submit an order just by opening it or changing a control.
(() => {
  // Only the private file opened by the launcher carries this per-run capability.
  // Remove the fragment before app.js initializes. Never include it in reports or API URLs.
  let launchKey = "";
  if (typeof window !== "undefined" && window.location?.protocol === "http:") {
    const boot = /^#(lab|l1c)\/open\/([a-f0-9]{64})$/.exec(window.location.hash);
    if (boot) {
      launchKey = boot[2];
      window.history.replaceState(null, "", boot[1] === "l1c" ? "/#l1c" : "/");
    }
    try {
      if (launchKey) window.sessionStorage.setItem("spotlite.launch", launchKey);
      else launchKey = window.sessionStorage.getItem("spotlite.launch") || "";
    } catch { /* keep authorization in memory for private browsing */ }
  }
  const hasAccess = s => !!s.launch_id && launchKey.length === 64 && launchKey.startsWith(s.launch_id);
  const inks = ["#92e5ba", "#ffbf74", "#8ecdfc"];
  const letter = i => String.fromCharCode(65 + i);
  const q = id => document.getElementById("l1c-" + id);
  const button = (name, label, style = "secondary", disabled = false) =>
    `<button type="button" class="${style}" data-l1c="${name}" ${disabled ? "disabled" : ""}>${esc(label)}</button>`;
  const clamp = (x, a, b) => Math.max(a, Math.min(b, x));
  // Use only same-origin Lab assets, even if a remote record has a URL field.
  function labURL(path) {
    const prefix = "/api/l1c/files/";
    if (typeof path !== "string" || !path.startsWith(prefix)) throw new Error("Invalid Lab asset URL.");
    const url = new URL(path, location.href);
    if (url.origin !== location.origin || !url.pathname.startsWith(prefix)) throw new Error("Invalid Lab asset URL.");
    return esc(url.pathname + url.search);
  }

  function commonGrid({preview, sources}) {
    const {bounds, width, height, crs, layers} = preview;
    if (!(width > 0 && height > 0) || bounds?.length !== 4 || !bounds.every(Number.isFinite) ||
        sources.length !== 3 || layers.length !== sources.length || sources.some((a,i) => a.id !== layers[i].id)) {
      throw new Error("These previews do not match the staged grid. Prepare the sources again.");
    }
    // Use raster edge coordinates, not the rounded preview PNG dimensions.
    const [west, south, east, north] = bounds;
    const scale = 1000 / Math.max(width, height);
    return {sources, layers, image: preview.image, width: width * scale, height: height * scale, crs,
      projected: ([x, y]) => [west + x * (east - west), north - y * (north - south)]};
  }

  const inBounds = p => Array.isArray(p) && p.length === 2 &&
    p.every(v => Number.isFinite(v) && v >= 0 && v <= 1);
  function editorState(s) {
    const settings = s.result?.settings || {};
    const rings = s.sources.map((_, i) => {
      const cutline = s.result?.cutlines?.[i];
      if (!cutline) return [];
      const ring = cutline.coordinates?.[0];
      if (cutline.type !== "Polygon" || !Array.isArray(ring) || ring.length < 4 || ring.length > 4097 ||
          !ring.every(inBounds) || ring[0].some((v,j) => v !== ring.at(-1)[j])) {
        throw new Error("Saved cutlines do not match this grid. Prepare the sources again.");
      }
      return ring.slice(0, -1);
    });
    const blend = {method: settings.method ?? "seam", feather: String(settings.feather_px ?? 32),
      gamma: String(settings.gamma ?? 1), balance: settings.balance ?? true};
    return {preview: s.preview.image, blend, selected: 0, rings, history: [], zoom: 1, x: 0, y: 0, pan: false};
  }

  function cutlineEditor(grid, edit) {
    const {selected, rings} = edit;
    const active = grid.sources[selected];
    const layers = [grid.image, grid.layers[selected].image].map((url, i) =>
      `<image x="0" y="0" width="${grid.width}" height="${grid.height}" preserveAspectRatio="none"
        href="${labURL(url)}" opacity="${i ? 1 : .4}"/>`
    ).join("");
    const tabs = grid.sources.map((a, i) =>
      `<button type="button" data-l1c="layer-${i}" style="--layer:${inks[i]}" aria-pressed="${i === selected}"
        title="${esc(a.label)}"><strong>${letter(i)}</strong>
        <span>${esc(a.capture ? date(a.capture) : a.label)}<small id="l1c-count-${i}">${rings[i].length}</small></span></button>`
    ).join("");
    return panel("Cutline editor", `
      <div class="l1c-layers" role="group" aria-label="Active source">${tabs}</div>
      <div class="l1c-toolbar">
        <div class="controls">
          ${button("draw", "Draw", "secondary small")}
          ${button("pan", "Pan", "secondary small")}
          ${button("undo", "Undo", "ghost small")}
          ${button("clear", "Clear cutline", "ghost small")}
        </div>
        <div class="controls">
          ${button("out", "−", "ghost small")}<output id="l1c-zoom"></output>
          ${button("in", "+", "ghost small")}${button("fit", "Fit", "ghost small")}
        </div>
      </div>
      <div class="l1c-mat">
        <svg id="l1c-map" aria-label="Cutline drawing surface for source ${letter(selected)}" tabindex="0"
          style="width:min(100%,${60 * grid.width / grid.height}vh);aspect-ratio:${grid.width}/${grid.height}"
          preserveAspectRatio="none">
          <g pointer-events="none">${layers}</g><g id="l1c-lines"></g>
        </svg>
      </div>
      <div class="l1c-caption"><span>${esc(active.label)}</span><output id="l1c-coordinate">${esc(grid.crs)}</output></div>
      <p class="panel-subtitle">Choose a source and click to keep the area inside a polygon. It closes at three points.
        Drag a vertex to adjust it, click an edge to insert a point, or select a vertex and press Delete.
        Clear the cutline to keep the full source.</p>
      <div role="status" id="l1c-cut-status"></div>`, `<span class="help">${esc(grid.crs)} · common grid</span>`);
  }

  // All edits use normalized [x,y] from the top-left edge of the common grid.
  // Map the cursor through the current SVG viewport rather than the panel size.
  function bindCutlines(root, grid, edit, onEdit) {
    const svg = q("map"), lines = q("lines");
    const {width, height} = grid;
    const cmd = name => root.querySelector(`[data-l1c="${name}"]`);
    let drag, focusIndex = -1;
    const ring = () => edit.rings[edit.selected];
    const remember = () => {
      edit.history.push({index: edit.selected, points: ring().slice()});
      if (edit.history.length > 100) edit.history.shift();
    };
    const xy = ([x, y]) => [x * width, y * height];
    const point = e => {
      const rect = svg.getBoundingClientRect();
      return [clamp(edit.x + (e.clientX - rect.left) / rect.width / edit.zoom, 0, 1),
              clamp(edit.y + (e.clientY - rect.top) / rect.height / edit.zoom, 0, 1)];
    };
    function paint() {
      const {x, y, zoom, selected, pan} = edit;
      svg.setAttribute("viewBox", [x * width, y * height, width / zoom, height / zoom].join(" "));
      svg.classList.toggle("panning", pan);
      const r = 5 * width / Math.max(1, svg.getBoundingClientRect().width) / zoom;
      const paths = edit.rings.map((points, i) => {
        const active = i === selected, complete = points.length >= 3;
        const shape = complete ? "polygon" : "polyline";
        q("count-" + i).textContent = points.length ? points.length + (complete ? " vertices" : " · unfinished") : "Full source";
        if (points.length < 2) return "";
        return `<${shape} points="${points.map(xy).join(" ")}" stroke="${inks[i]}"
          stroke-width="${active ? 2.5 : 1.5}" stroke-dasharray="${active ? "none" : "6 5"}"
          vector-effect="non-scaling-stroke" fill="${active && complete ? inks[i] : "none"}"
          fill-opacity=".13" pointer-events="none"/>`;
      });
      if (ring().length >= 3) {
        const shape = ring().map(xy).join(" L");
        paths.unshift(`<path d="M0,0 H${width} V${height} H0 Z M${shape} Z"
          fill="#091415" fill-rule="evenodd" opacity=".46" pointer-events="none"/>`);
      }
      if (!pan) {
        const points = ring();
        points.forEach((p, i) => {
          if (points.length < 3 && i === points.length - 1) return;
          const [a, b] = xy(p), [c, d] = xy(points[(i + 1) % points.length]);
          paths.push(`<line x1="${a}" y1="${b}" x2="${c}" y2="${d}" data-edge="${i}"
            stroke="transparent" stroke-width="${2 * r}" />`);
        });
        points.forEach((p, i) => {
          const [cx, cy] = xy(p);
          paths.push(`<circle data-vertex="${i}" cx="${cx}" cy="${cy}" r="${r}"
            stroke="#102322" stroke-width="1.8" vector-effect="non-scaling-stroke"
            fill="${focusIndex === i ? "#fff" : inks[selected]}"/>`);
        });
      }
      lines.innerHTML = paths.join("");
      q("zoom").textContent = Math.round(zoom * 100) + "%";
      for (const mode of ["pan", "draw"]) cmd(mode).setAttribute("aria-pressed", String(mode === (pan ? "pan" : "draw")));
      cmd("in").disabled = zoom >= 8;
      cmd("out").disabled = zoom <= 1;
      cmd("undo").disabled = !edit.history.length;
      cmd("clear").disabled = !ring().length;
      const partial = edit.rings.flatMap((p, i) => p.length && p.length < 3 ? [letter(i)] : []);
      q("cut-status").textContent = partial.length ? "Add at least three points or clear the cutline on " + partial.join(", ") + "." : "";
      onEdit();
    }
    function zoomBy(factor) {
      const zoom = clamp(edit.zoom * factor, 1, 8);
      const offset = (1 / edit.zoom - 1 / zoom) / 2;
      edit.x = clamp(edit.x + offset, 0, 1 - 1 / zoom);
      edit.y = clamp(edit.y + offset, 0, 1 - 1 / zoom);
      edit.zoom = zoom;
      paint();
    }
    cmd("fit").onclick = () => zoomBy(0);
    cmd("out").onclick = () => zoomBy(.5);
    cmd("in").onclick = () => zoomBy(2);
    cmd("draw").onclick = () => { edit.pan = false; paint(); };
    cmd("pan").onclick = () => { edit.pan = true; paint(); };
    cmd("clear").onclick = () => { remember(); edit.rings[edit.selected] = []; focusIndex = -1; paint(); };
    cmd("undo").onclick = () => {
      const last = edit.history.pop();
      if (!last) return;
      edit.rings[last.index] = last.points;
      focusIndex = -1;
      if (last.index !== edit.selected) cmd("layer-" + last.index).click();
      else paint();
    };
    svg.onpointerdown = e => {
      if (drag || e.button !== 0) return;
      if (!edit.pan && e.target.dataset.vertex === undefined && ring().length >= 4096) {
        toast("A cutline can have up to 4,096 vertices.", true);
        return;
      }
      svg.focus({preventScroll: true});
      svg.setPointerCapture(e.pointerId);
      drag = {id: e.pointerId, x: e.clientX, y: e.clientY, ox: edit.x, oy: edit.y, pan: edit.pan};
      if (drag.pan) return;
      const {vertex, edge} = e.target.dataset;
      if (vertex !== undefined) focusIndex = Number(vertex);
      else {
        remember();
        focusIndex = edge !== undefined ? Number(edge) + 1 : ring().length;
        ring().splice(focusIndex, 0, point(e));
        drag.changed = true;
      }
      paint();
    };
    svg.onpointermove = e => {
      const p = point(e);
      q("coordinate").textContent = grid.projected(p).map(n => num(n, grid.crs === "EPSG:4326" ? 6 : 1)).join(", ");
      if (drag?.id !== e.pointerId) return;
      if (drag.pan) {
        const rect = svg.getBoundingClientRect();
        edit.x = clamp(drag.ox + (drag.x - e.clientX) / rect.width / edit.zoom, 0, 1 - 1 / edit.zoom);
        edit.y = clamp(drag.oy + (drag.y - e.clientY) / rect.height / edit.zoom, 0, 1 - 1 / edit.zoom);
      } else {
        if (!drag.changed) remember();
        drag.changed = true;
        ring()[focusIndex] = p;
      }
      paint();
    };
    svg.onpointerleave = () => q("coordinate").textContent = grid.crs;
    svg.onlostpointercapture = () => { drag = null; };
    svg.onkeydown = e => {
      if (focusIndex >= 0 && !drag && !edit.pan && ["Backspace", "Delete"].includes(e.key)) {
        e.preventDefault();
        remember(); ring().splice(focusIndex, 1); focusIndex = -1; paint();
      }
    };
    paint();
  }

  const areas = {
    "Big Spring": "-101.51, 32.19, -101.49, 32.21",
    "Reviewed pad": "-93.59, 32.01, -93.57, 32.03",
    "Long Beach": "-118.2240, 33.7433, -118.2114, 33.7545",
    "Phoenix": "-112.105, 33.435, -112.065, 33.475"
  };
  const day = n => new Date(Date.now() - n * 86400000).toISOString().slice(0, 10);
  const confirmation = "ORDER 3 L1C STRIPS";
  const ui = {
    state: null, page: null, pending: false, error: "", timer: null, operation: null, searched: false,
    selected: new Set(), search: {bbox: areas["Big Spring"], start: "2025-01-01", end: day(0)},
    terrain: {mode: "dem", dem: "", height: "", resolution: "0.8"},
    editor: null
  };
  const locked = () => ui.pending || ui.state?.busy;
  const eligible = c => c.eligible === true && !c.reasons?.length && Number.isFinite(c.length_km) &&
    c.length_km > 0 && c.length_km <= 13 && c.cloud_percent === 0 && Number.isFinite(c.max_gsd) &&
    c.max_gsd > 0 && c.max_gsd <= .8 && c.outcome_id && Number.isFinite(Date.parse(c.capture)) &&
    /^[a-f0-9]{64}$/.test(c.evidence_sha256);
  const chosen = (s, selection) => s.candidates.filter(c => eligible(c) && selection.has(c.outcome_id))
    .sort((a,b) => Date.parse(a.capture) - Date.parse(b.capture));
  function orderRequest(s, selection, phrase) {
    const rows = chosen(s, selection);
    if (!s.configured || s.busy || phrase !== confirmation || rows.length !== 3 || selection.size !== 3 ||
        new Set(rows.map(c => c.outcome_id)).size !== 3 ||
        new Set(rows.map(c => new Date(c.capture).toISOString().slice(0, 10))).size !== 3) return null;
    const finished = s.orders.every(o => ["staged", "failed", "unsubmitted"].includes(o.status));
    const resume = s.orders.some(o => o.status === "unsubmitted") &&
      s.orders.every(o => o.status !== "unconfirmed" && selection.has(o.outcome));
    if (!finished && !resume) return null;
    return {outcomes: rows.map(c => c.outcome_id), evidence: rows.map(c => c.evidence_sha256), confirmation};
  }
  const canOrder = () => !locked() && !ui.error && !!orderRequest(ui.state, ui.selected, confirmation);

  function parseDates({start, end}) {
    const days = (Date.parse(end) - Date.parse(start)) / 86400000;
    if (!Number.isFinite(days) || days < 0 || days > 1096) {
      throw new Error("Choose a date range of up to three years.");
    }
    return {start, end};
  }

  function parseSearch({bbox, start, end}) {
    const box = bbox.split(",").map(s => s.trim() === "" ? NaN : Number(s));
    const [w, s, e, n] = box;
    if (box.length !== 4 || !box.every(Number.isFinite) || w < -180 || s < -90 || e > 180 || n > 90 ||
        w >= e || s >= n || e - w > .5 || n - s > .5) throw new Error("Enter west, south, east, north in degrees. Each side can span up to 0.5°.");
    return {bbox: box, ...parseDates({start, end})};
  }

  function canSearch(s) {
    const interrupted = s.orders.some(o => o.status === "unconfirmed") ||
      (s.orders.some(o => o.status === "unsubmitted") && s.orders.some(o => !["unsubmitted", "failed", "staged"].includes(o.status)));
    return s.configured && !s.busy && !interrupted;
  }

  function archiveForm(s) {
    const disabled = ui.pending || !canSearch(s);
    return panel("Search Quickview-visual", `
      <div class="controls l1c-areas">${Object.keys(areas).map((name,i) => button("area-" + i, name, "ghost small")).join("")}</div>
      ${field("West, south, east, north", input("l1c-bbox", ui.search.bbox, "text"), "WGS84 degrees · up to 0.5° per side")}
      <div class="l1c-pair">
        ${field("Start date", input("l1c-start", ui.search.start, "date"))}
        ${field("End date", input("l1c-end", ui.search.end, "date"))}
      </div>
      <div class="fact-list">
        ${fact("Full strip length", "≤ 13 km")}
        ${fact("Ground sampling", "≤ 0.8 m")}
        ${fact("Reported cloud cover", "0%")}
        ${fact("Target", "3 overlapping captures")}
      </div>
      ${button("search", "Search archive", "primary button-full", disabled)}
      ${button("scan", "Find a demo trio", "secondary button-full", disabled || s.can_scan !== true)}
      ${s.can_scan === true ? '<p class="panel-subtitle">The demo search checks preset desert and port areas over the chosen dates. It stops at the first verified overlapping trio.</p>' : ""}
      ${!locked() && s.configured && !canSearch(s) ? '<div class="notice warn">Resume the interrupted batch in Orders before starting another search.</div>' : ""}
      ${s.configured ? '<p class="help">Both searches are read-only. Review the selected strips before ordering through the default contract.</p>' :
        '<div class="notice warn">Live search and ordering need Satellogic credentials and a default contract. Local processing is available.</div>'}`);
  }

  function localSources(readOnly = false) {
    const ids = (S.state.demos?.mosaic_temporal || []).filter(id => asset(id) && (!offline || offline.previews[id]));
    const cards = ids.map(id => {
      const a = asset(id);
      return `<div class="tile-card">
        <img src="${esc(preview(id,384))}" alt="${esc(a.label)}">
        <div class="tile-info"><b>${esc(date(a.capture))}</b><small>${num(a.product_gsd)} m GSD</small></div>
      </div>`;
    }).join("");
    const example = panel("Quickview diagnostic", `
      ${cards ? `<div class="three">${cards}</div>` : ""}
      <p class="panel-subtitle">${ids.length === 3 ? "Try cutlines, color balancing and blending with three cached Quickview-visual windows from different dates. This bypasses ordering and RPC orthorectification." : "The diagnostic requires all three local Quickview-visual windows. Stage the Lab examples first."}</p>
      ${readOnly ? "" : button("demo", "Open diagnostic mosaic", "secondary", locked() || ids.length !== 3)}`,
      '<span class="help">L1B · local imagery</span>');
    if (readOnly) return example;
    return `<div class="stack">${example}${panel("Local L1C deliveries", `
      <p class="panel-subtitle">Place each delivered strip’s images and RPCs in its own outcome folder or UUID.zip package. Load exactly three strips without an archive request.</p>
      <code class="l1c-path">runtime/lab/l1c/inbox/&lt;outcome UUID&gt;/</code>
      ${button("local", "Load local strips", "secondary", locked())}`)}</div>`;
  }

  function stripList(s) {
    const accepted = s.candidates.filter(eligible);
    const rows = s.candidates.map((c, i) => {
      const selected = ui.selected.has(c.outcome_id), ok = eligible(c);
      const disabled = locked() || !ok || (!selected && ui.selected.size >= 3);
      return `<tr class="${selected ? "selected-row" : ""}">
        <td><input type="checkbox" data-strip="${i}" aria-label="Select capture ${i+1}" ${selected ? "checked" : ""} ${disabled ? "disabled" : ""}></td>
        <td>${i+1}</td><td>${esc(stamp(c.capture))}</td>
        <td>${num(c.length_km, 3)}</td><td>${num(c.max_gsd, 3)}</td><td>${num(c.cloud_percent, 1)}</td>
        <td class="${ok ? "badge-clear" : "badge-cloud"}">${ok ? "Eligible" : esc(c.reasons?.join(" · ") || "Unverified")}</td>
        <td>${esc(c.outcome_id)}</td></tr>`;
    }).join("");
    const blank = !ui.selected.size;
    const recommended = !s.orders.length && s.overlap_km2 > 0 && s.selected.length === 3 &&
      ui.selected.size === 3 && s.selected.every(id => ui.selected.has(id));
    const summary = recommended ? num(s.overlap_km2, 2) + " km² shared by all three strips" :
      ui.selected.size + " selected · order boundaries in WGS84";
    return `<div class="stack">
      ${s.truncated ? `<div class="notice warn">Checked the latest ${s.candidates.length} of ${esc(s.total_outcomes)} captures. Narrow the dates to inspect older captures.</div>` : ""}
      ${s.candidates.some(c => c.geometry) ? panel("Full strip footprints", `<div class="canvas-wrap"><canvas id="l1c-footprints" class="map-canvas"></canvas>
        <span class="map-key">${esc(summary)}</span></div>`,
        `<span class="help">${accepted.length} of ${s.candidates.length} eligible</span>`) : ""}
      ${panel("Quickview-visual captures", `
        <div class="table-wrap" id="l1c-strips"><table class="table">
          <thead><tr><th></th><th>#</th><th>Capture UTC</th><th>km</th><th>GSD m</th><th>Cloud %</th><th>Status</th><th>Outcome</th></tr></thead>
          <tbody>${rows}</tbody></table></div>
        <p class="panel-subtitle">Select overlapping strips on three different UTC dates. Each order covers one complete strip, including areas outside the search box.</p>
        ${accepted.length < 3 ? '<div class="notice warn">Fewer than three strips meet every limit. Try a different area or date range.</div>' : ""}
        ${!locked() && ui.selected.size === 3 && !canOrder() ? '<div class="notice warn">Check the capture dates and resolve any pending orders before review.</div>' : ""}
        <div class="controls end">${button("clear-set", "Clear selection", "ghost", locked() || blank)}
          ${button("review", "Review " + ui.selected.size + " of 3 strips", "primary", !canOrder())}</div>`)}
    </div>`;
  }

  function searchReport(s) {
    if (!s.scanned?.length) return "";
    const rows = s.scanned.map(area => `<tr>
      <td>${esc(area.label)}</td><td>${esc(area.screened ?? "—")}</td>
      <td>${esc(area.checked)}${area.truncated ? " · capped" : ""}</td><td>${esc(area.eligible)}</td>
    </tr>`).join("");
    const found = s.selected.length === 3 && s.overlap_km2 > 0;
    const message = found ? "The archive search found three overlapping captures." :
      "No verified trio was found in these areas. Try another date range.";
    return panel("Demo search", `
      <p class="panel-subtitle">${message}</p>
      <div class="table-wrap"><table class="table">
        <thead><tr><th>Area</th><th>Screened</th><th>Full checks</th><th>Eligible</th></tr></thead>
        <tbody>${rows}</tbody></table></div>
      ${s.scanned.some(a => a.truncated) ? '<p class="help">Some areas reached the search limit. Narrow the dates to inspect more captures.</p>' : ""}`,
      `<span class="help">${s.scanned.length} ${s.scanned.length === 1 ? "area" : "areas"} checked</span>`);
  }

  function discover(s) {
    const empty = ui.searched && !locked() && !s.scanned?.length ?
      '<div class="notice warn">No matching Quickview-visual captures. Try another area or date range.</div>' : "";
    const label = s.search_area?.label && s.scanned?.length ? `<h2>Results for ${esc(s.search_area.label)}</h2>` : "";
    return `<div class="layout-main wide-aside">
      <div class="stack">${label}${s.candidates.length ? stripList(s) : empty}${searchReport(s)}${localSources()}</div>
      ${archiveForm(s)}</div>`;
  }

  function cachedThumbnail(c, assets) {
    const corners = c.footprint?.coordinates?.[0];
    if (!Array.isArray(corners) || !corners.length) return null;
    for (const a of assets) {
      if (a.group !== "archive" || a.outcome !== c.outcome_id ||
          a.processor !== "bounded_remote_chip" || !a.item_id?.includes("QUICKVIEW_VISUAL_THUMBNAIL") ||
          a.pixel_size?.[0] !== 20 || a.pixel_size?.[1] !== 20 || !Array.isArray(a.wgs84_bbox)) continue;
      const [west,south,east,north] = a.wgs84_bbox;
      if (corners.every(([x,y]) => x >= west && x <= east && y >= south && y <= north)) return a.id;
    }
    return null;
  }

  function matchingChips(rows, assets) {
    // Multiple crops of a single tile may exist. Match a common grid cell
    // across all dates and prefer the latest read on that grid.
    if (rows.length !== 3) return null;
    const all = Array.from(assets).reverse();
    const choices = rows.map(c => all.filter(a =>
      a.group === "archive" && a.outcome === c.outcome_id && a.processor === "bounded_remote_chip" &&
      c.tile_ids?.includes(a.item_id) && Math.min(a.width, a.height) >= 160 && a.width*a.height <= 4000000));
    const key = a => /_MS_(\d{1,2}[NS]_\d+_\d+)_/.exec(a.item_id)?.[1];
    for (const a of choices[0]) {
      if (!key(a)) continue;
      const selection = choices.map(list => list.find(item => key(item) === key(a)));
      if (selection.every(Boolean)) return selection.map(item => item.id);
    }
    return null;
  }

  function reviewPreview(c) {
    const id = cachedThumbnail(c, S.assets.values());
    return id ? `<a href="${esc(preview(id,1024))}" target="_blank" rel="noopener">
      <img class="l1c-thumb" src="${esc(preview(id,512))}" alt="Quickview overview · ${esc(stamp(c.capture))}">
      View 20 m Quickview preview ↗</a>` : "";
  }

  function review() {
    const rows = chosen(ui.state, ui.selected);
    const windows = ui.state.can_register_chips && matchingChips(rows, S.assets.values());
    const strips = rows.map((c, i) => `<article>
      <h3>${letter(i)} · ${esc(stamp(c.capture))}</h3>
      ${reviewPreview(c)}
      <code>${esc(c.outcome_id)}</code>
      <div>${num(c.length_km,3)} km · ${num(c.max_gsd,3)} m GSD · ${num(c.cloud_percent,1)}% cloud</div>
      ${c.length_margin_m ? `<small>Length check includes ${num(c.length_margin_m,0)} m margin · ${esc(c.item_count)} source tiles</small>` : ""}</article>`).join("");
    return `<div class="layout-main wide-aside">
      ${panel("Review full L1C strips", `<div class="l1c-records l1c-review">${strips}</div>`, button("discover", "Edit selection", "ghost small"))}
      <div class="stack">
      ${windows ? panel("Try the cached imagery", `
        <p class="panel-subtitle">Register three matching L1B windows against the middle date and try the cutline editor. These chips cover part of each strip. No orders or network requests.</p>
        ${button("windows", "Register & blend windows", "secondary button-full", locked())}`) : ""}
      ${panel("Submit to Satellogic", `
        <div class="notice warn">Live orders use your default Satellogic contract. Charges may apply. Existing receipts are reused.
          <br>Contract fingerprint · ${esc(ui.state.contract_ref || "unavailable")}</div>
        ${hasAccess(ui.state) ? "" : `<div class="notice">To submit orders, open the private launch file on this Mac and review the three strips again.
          <code class="l1c-path">runtime/lab/l1c/open-${esc(location.port)}.html</code></div>`}
        ${field("Type " + confirmation, input("l1c-confirm", "", "text", 'autocomplete="off" spellcheck="false"'))}
        ${button("submit", "Order 3 L1C strips", "primary button-full", true)}`)}</div>
    </div>`;
  }

  function orders(s) {
    const staged = Math.max(s.mode === "archive" ? s.sources.length : 0, s.orders.filter(o => o.status === "staged").length);
    const cards = s.orders.map((o, i) => `<article><h3>${letter(i)} · ${esc(o.status)}</h3>
      <div>Outcome <code>${esc(o.outcome)}</code></div>
      <div>Order <code>${esc(o.order_id || "Awaiting provider ID")}</code></div>
      <div>${esc(o.detail)}${o.frames ? " · " + esc(o.frames) + " frames" : ""}</div></article>`).join("");
    return `<div class="layout-main">
      ${panel("Provider orders", `<div class="l1c-records">${cards || "Waiting for provider acknowledgements…"}</div>`)}
      ${panel("Delivery", `
        ${s.orders.some(o => o.status === "unconfirmed") ? '<div class="notice warn">A submission has no confirmed receipt. Check orders to reconcile the existing request.</div>' : ""}
        <p class="panel-subtitle">The Lab checks order status and stages delivered strips locally. Pausing checks leaves orders active at Satellogic.</p>
        <div class="fact-list">${fact("Staged strips", staged + " of 3")}</div>
        ${s.orders.some(o => o.status === "unsubmitted") && !s.orders.some(o => o.status === "unconfirmed") ? button("resume-review", "Review remaining orders", "secondary button-full", locked()) : ""}
        ${s.mode === "archive" && s.sources.length === 3 ? button("prepare", "Orthorectify strips", "primary button-full", locked()) :
          button("sync", "Check orders and stage", "primary button-full", locked() || !s.configured || !s.orders.length)}`)}
    </div>`;
  }

  function terrainPanel(s) {
    const t = ui.terrain, dem = t.mode === "dem";
    const dems = [["", "Choose elevation file"], ...s.dems.map(d => [d, d])];
    const records = s.sources.map((source, i) => `<article>
      <h3>${letter(i)} · ${esc(source.label)}</h3>
      <code>${esc(source.id)}</code><div>${esc(stamp(source.capture))} · ${esc(source.frames)} frames</div>
    </article>`).join("");
    return `<div class="layout-main wide-aside">
      ${panel("Staged L1C strips", `<div class="l1c-records">${records}</div>`, '<span class="help">Ortho-ready imagery + RPCs</span>')}
      ${panel("RPC orthorectification", `
        <p class="panel-subtitle">Project all three strips onto one grid. Supply terrain elevation in metres relative to the WGS84 ellipsoid.</p>
        ${s.can_fetch_terrain && s.mode === "archive" ? `<div class="notice">
          ${button("terrain", "Download public terrain", "secondary small", locked())}
          <p>Fetch Copernicus GLO-30 and the EGM2008 geoid from AWS and PROJ. Only public tile names leave this Mac. Up to 352 MiB. No imagery or credentials are sent.</p></div>` : ""}
        ${field("Terrain model", select("l1c-mode", [["dem", "Elevation raster (DEM)"], ["height", "Constant ellipsoid height"]], t.mode))}
        ${dem ? field("Local DEM", select("l1c-dem", dems, t.dem)) +
          '<code class="l1c-path">runtime/lab/l1c/dem/</code>' + button("refresh", "Refresh DEM list", "ghost small", locked()) :
          field("Ellipsoid height (m)", input("l1c-height", t.height, "number", 'min="-1000" max="10000" step="any" required'),
          "Use a known height over flat ground. Terrain relief can shift features.")}
        ${field("Output grid (m)", input("l1c-resolution", t.resolution, "number", 'min="0.5" max="5" step="any" required'), "0.5 to 5 metres per pixel")}
        ${button("ortho", "Prepare common grid", "primary button-full", true)}`)}
    </div>`;
  }

  function composePanel(s, grid) {
    const b = ui.editor.blend;
    const modes = [["seam", "Automatic seam"], ["first", "First valid · A → B → C"], ["median", "Temporal median"]];
    return `<div class="layout-main">
      ${cutlineEditor(grid, ui.editor)}
      ${panel("Composite settings", `
        ${field("Pixel selection", select("l1c-method", modes, b.method))}
        ${field("Feather width (pixels)", input("l1c-feather", b.feather, "number", 'min="0" max="256" step="1" required'),
          "Blend across seams. Use 0 for a hard boundary.")}
        ${field("Display gamma", input("l1c-gamma", b.gamma, "number", 'min="0.1" max="5" step="any" required'))}
        ${check("l1c-balance", "Balance colors from matching overlap areas", b.balance)}
        <hr class="divider">
        <div class="fact-list">
          ${fact("Preview grid", s.preview.width + " × " + s.preview.height + " px")}
          ${fact("Output", "RGB · 8-bit GeoTIFF")}
        </div>
        ${button("mosaic", "Build mosaic", "primary button-full", true)}
        <p class="help">Use the source strips for quantitative measurements. The displayed mosaic uses a visual stretch.</p>`)}
    </div>`;
  }

  function resultPanel(s) {
    const {image, download, support, metadata, report} = s.result;
    const warnings = (report.warnings || []).map(w => `<div class="notice warn">${esc(w)}</div>`).join("");
    return `<div class="layout-main">
      ${panel("RGB mosaic", `
        <div data-comparison="l1c-final" class="viewer"><div class="image-stage tall-stage">
          <img src="${labURL(image)}" alt="Composite of three ${["demo","windows"].includes(s.mode) ? "Quickview windows" : "L1C strips"}" draggable="false">
        </div></div>`, zoomControls("l1c-final"))}
      ${panel("Mosaic report", `
        <div class="fact-list">
          ${fact("Dimensions", report.width + " × " + report.height)}
          ${fact("Format", "RGB · 8-bit")}
          ${report.method ? fact("Composite", {seam: "Automatic seam", first: "First valid", median: "Median"}[report.method]) : ""}
          ${report.rendered_feather_px != null ? fact("Feather", report.rendered_feather_px + " px") : ""}
          ${report.balance_enabled != null ? fact("Color balance", report.balance_enabled ? "On" : "Off") : ""}
          ${fact("Coverage", num(report.coverage_fraction * 100, 1) + "%")}
          ${fact("Overlap", num(report.overlap_fraction * 100, 1) + "%")}
        </div>
        ${warnings}
        <div class="l1c-exports">
          ${s.mode === "windows" && s.result.review ? `<a class="download-link" href="${labURL(s.result.review)}" download>Save offline comparison ↓</a>` : ""}
          <a class="download-link" href="${labURL(download)}" download>Download RGB GeoTIFF ↓</a>
          <a class="download-link" href="${labURL(support)}" download>Download source count ↓</a>
          <a class="download-link" href="${labURL(metadata)}" download>Download report JSON ↓</a>
        </div>
        <p class="help">The count raster shows how many valid sources remain at each pixel after clipping. Zero marks a gap.</p>
        ${button("compose", "Edit cutlines", "secondary button-full", locked() || !s.preview)}`)}
    </div>`;
  }

  function buildTerrain(t, dems) {
    const useDEM = t.mode === "dem";
    if (useDEM && !dems.includes(t.dem)) return null;
    if (!(+t.resolution >= .5 && +t.resolution <= 5)) return null;
    if (!useDEM && (!t.height.trim() || !(+t.height >= -1000 && +t.height <= 10000))) return null;
    return {dem: useDEM ? t.dem : null, height: useDEM ? null : Number(t.height), resolution: Number(t.resolution)};
  }

  function buildMosaic({rings, blend, preview}) {
    const {method, feather, balance, gamma} = blend;
    if (!["seam", "first", "median"].includes(method) || typeof balance !== "boolean" ||
        rings.length !== 3 || rings.some(p => p.length && (p.length < 3 || p.length > 4096 || !p.every(inBounds))) ||
        !(+gamma >= .1 && +gamma <= 5)) return null;
    if (method !== "median" && (!feather.trim() || !Number.isInteger(+feather) || +feather < 0 || +feather > 256)) return null;
    // The Lab inverse-projects these normalized polygon rings to WGS84 using
    // the native affine grid before invoking the compositing library.
    const cutlines = rings.map(p => p.length ? {type: "Polygon", coordinates: [[...p, p[0]]]} : null);
    return {method, feather_px: method === "median" ? 0 : +feather, balance, gamma: +gamma, cutlines, preview};
  }

  function drawStripMap(s) {
    const rows = [];
    for (const [index, c] of s.candidates.entries()) {
      const g = c.geometry;
      const points = g?.type === "Polygon" ? g.coordinates[0] :
        g?.type === "MultiPolygon" ? g.coordinates.flatMap(p => p[0]) : [];
      if (!points.length) continue;
      const bbox = points.reduce(([w,b,e,n], [x,y]) => [Math.min(x,w), Math.min(y,b), Math.max(x,e), Math.max(y,n)],
        [Infinity, Infinity, -Infinity, -Infinity]);
      rows.push({key: c.outcome_id, geometry: g, bbox, mapLabel: String(index + 1)});
    }
    drawFootprints(q("footprints"), rows, ui.selected, {imagery: false});
  }

  function bindEditorPanel(s, grid) {
    const enable = () => {
      q("feather").disabled = ui.editor.blend.method === "median";
      q("root").querySelector('[data-l1c="mosaic"]').disabled = locked() || !buildMosaic(ui.editor);
    };
    bindCutlines(q("root"), grid, ui.editor, enable);
    for (const id of ["method", "feather", "balance", "gamma"]) {
      q(id).oninput = e => {
        ui.editor.blend[id] = id === "balance" ? e.target.checked : e.target.value;
        enable();
      };
    }
  }

  function bindForm(s) {
    for (const label of q("root").querySelectorAll(".field label")) {
      label.htmlFor = label.nextElementSibling.id;
    }
    if (ui.page === "discover") {
      for (const id of ["bbox", "start", "end"]) q(id).oninput = e => ui.search[id] = e.target.value;
      for (const checkbox of q("root").querySelectorAll("[data-strip]")) {
        checkbox.onchange = () => {
          const c = s.candidates[Number(checkbox.dataset.strip)];
          if (locked() || !eligible(c)) return;
          if (checkbox.checked && ui.selected.size < 3) ui.selected.add(c.outcome_id);
          else ui.selected.delete(c.outcome_id);
          const scrollTop = q("strips").scrollTop, scrollLeft = q("strips").scrollLeft;
          redraw();
          q("strips").scrollTo(scrollLeft, scrollTop);
        };
      }
      if (q("footprints")) drawStripMap(s);
    } else if (ui.page === "review") {
      q("confirm").oninput = e => q("root").querySelector('[data-l1c="submit"]').disabled =
        !hasAccess(s) || !canOrder() || e.target.value !== confirmation;
    } else if (ui.page === "prepare") {
      const enable = () => q("root").querySelector('[data-l1c="ortho"]').disabled = locked() || !buildTerrain(ui.terrain, s.dems);
      q("mode").onchange = e => { ui.terrain.mode = e.target.value; redraw(); };
      for (const id of ["dem", "height", "resolution"]) {
        if (q(id)) q(id).oninput = e => { ui.terrain[id] = e.target.value; enable(); };
      }
      enable();
    } else if (ui.page === "compose") {
      bindEditorPanel(s, commonGrid(s));
    } else if (ui.page === "result") {
      bindComparisons(q("root"));
    }
  }

  function pages(s) {
    return [
      ["discover", "Find strips", true],
      ["orders", "Orders", s.orders.length || ui.operation === "submit"],
      ["prepare", "Orthorectify", ["archive","local"].includes(s.mode) && s.sources.length === 3],
      ["compose", "Mosaic", s.preview],
      ["result", "Output", s.result]
    ];
  }
  function latest(s) {
    return pages(s).filter(p => p[2]).at(-1)[0];
  }

  function layout(s) {
    const steps = pages(s).map(([page, title, available], i) => {
      const active = ui.page === page || (ui.page === "review" && page === "discover");
      return button(page, (i + 1) + "  " + title, active ? "active" : "", !available);
    }).join("");
    const nav = `<div class="l1c-toolbar"><div class="tabs">${steps}</div>
      ${button("simple", "Quick L1B mosaic →", "ghost small")}</div>`;
    const demo = ["demo","windows"].includes(s.mode) && ["compose","result"].includes(ui.page);
    const progress = locked() ? `<div class="job-banner" role="status"><span class="spinner"></span>
      <span id="l1c-progress">${esc(ui.pending && !s.busy ? "Contacting local Lab…" : s.progress || "Working…")}</span>
      ${s.polling ? button("pause", "Pause checks", "secondary small", ui.pending || ui.operation === "pause") : ""}</div>` : "";
    const error = ui.error || s.error;
    const message = error ? `<div class="notice error" role="alert">${esc(error)} ${button("refresh", "Refresh status", "ghost small", ui.pending)}</div>` : "";
    const scores = s.mode === "windows" && demo ? (s.preparation?.registration || []).map((r,i) =>
      r.method === "anchor" ? letter(i) + " · fixed reference" :
      letter(i) + " · " + esc(r.method) + " · correlation " + num(r.before,3) + " → " + num(r.after,3)).join(" &nbsp; | &nbsp; ") : "";
    const description = scores ? `<div class="notice">Quickview L1B window test · No L1C processing<br>${scores}</div>` : demo ? '<div class="notice warn">Diagnostic run · Three local L1B windows. No L1C strips were ordered or orthorectified for this result.</div>' : "";
    let body;
    if (ui.page === "compose") {
      const grid = commonGrid(s);
      if (ui.editor?.preview !== s.preview.image) ui.editor = editorState(s);
      body = composePanel(s, grid);
    } else {
      const builders = {discover, review, orders, prepare: terrainPanel, result: resultPanel};
      body = builders[ui.page](s);
    }
    const status = !locked() && !error && ui.page === "orders" && s.mode === "archive" && s.progress ?
      `<div class="notice" role="status">${esc(s.progress)}</div>` : "";
    return nav + description + progress + message + status + (locked() ? `<div inert>${body}</div>` : body);
  }

  // A provider request can take minutes. The Lab owns the polling loop, so
  // refreshing the browser must only read state, never repeat a submission.
  function schedule() {
    clearTimeout(ui.timer);
    if (q("root") && ui.state?.busy && !ui.pending && !ui.error) {
      ui.timer = setTimeout(() => { if (q("root")) request(); }, 1200);
    }
  }

  function redraw() {
    const root = q("root");
    if (!root) return;
    try {
      if (offline) {
        root.innerHTML = `<div class="notice">Read-only preview. Launch Spotlite Lab locally to order strips, process RPCs and export mosaics.</div>
          <div class="layout-main">${localSources(true)}
          ${panel("Local workflow", `<p class="panel-subtitle">Search Quickview-visual or import three delivered L1C strips. Orthorectify them with terrain heights before drawing cutlines and balancing colors.</p>${button("simple", "Quick L1B mosaic →")}`)}</div>`;
      } else if (!ui.state) {
        root.innerHTML = ui.error ? `<div class="notice error" role="alert">${esc(ui.error)} ${button("refresh", "Retry")}</div>` :
          '<div class="loading"><span class="spinner"></span>Checking L1C staging…</div>';
      } else {
        root.innerHTML = layout(ui.state);
        bindForm(ui.state);
      }
    } catch (e) {
      root.innerHTML = `<div class="notice error" role="alert">${esc(e.message)} ${button("discover", "Find strips")}</div>`;
    }
    schedule();
  }

  function receive(s) {
    const initial = !ui.state;
    ui.state = s;
    // The Lab can launch with a read-only discovery already running. Follow
    // that job through GETs without starting a second archive search.
    if (s.busy && !ui.operation && ["search", "scan", "verify", "terrain"].includes(s.operation)) ui.operation = s.operation;
    const searching = ["search", "scan", "verify"].includes(ui.operation);
    if (initial || (!s.busy && !s.error && searching)) {
      if (searching || s.search_area) ui.searched = true;
      if (s.search_area?.bbox?.length === 4) {
        const {bbox, start, end} = s.search_area;
        ui.search = {bbox: bbox.join(", "), start, end};
      }
      const selected = new Set(s.selected);
      ui.selected = new Set(s.candidates.filter(c => eligible(c) && selected.has(c.outcome_id)).map(c => c.outcome_id));
    }
    if (!s.busy && !s.error && (initial || ui.operation === "terrain") && s.terrain_file && s.dems.includes(s.terrain_file)) {
      ui.terrain = {...ui.terrain, mode: "dem", height: "", dem: s.terrain_file};
    }
    if (initial && searching) ui.page = "discover";
    else if (initial || (ui.page !== "review" && !pages(s).some(p => p[0] === ui.page && p[2]))) ui.page = latest(s);
    if (!s.busy && ui.operation) {
      if (!s.error) {
        const next = {search: "discover", scan: "discover", verify: "discover", terrain: "prepare", submit: "orders", sync: "orders", local: "prepare",
          demo: "compose", windows: "compose", ortho: "compose", mosaic: "result"}[ui.operation];
        if (pages(s).some(p => p[0] === next && p[2])) ui.page = next;
      }
      ui.operation = null;
    }
  }

  async function request(action, data = {}) {
    if (offline || ui.pending || (action && action !== "pause" && ui.state?.busy)) return;
    clearTimeout(ui.timer);
    const previous = ui.state, page = ui.page;
    ui.pending = true;
    ui.error = "";
    if (action) {
      ui.operation = action;
      if (action === "submit" || action === "sync") ui.page = "orders";
      redraw();
    }
    try {
      receive(action ? await post("/api/l1c/" + action, data) : await api("/api/l1c/state"));
    } catch (e) {
      ui.error = e.message;
      if (action) ui.operation = null;
      if (action === "submit") {
        // A lost response is not evidence that the provider rejected an order.
        ui.error += " Check order status before submitting again.";
        try { receive(await api("/api/l1c/state")); } catch { /* Keep the original failure visible. */ }
      }
    } finally {
      ui.pending = false;
      const s = ui.state;
      // Keep the existing SVG and PNGs during long jobs. The Lab deliberately
      // does not cache private previews in the browser.
      if (!action && !ui.error && previous?.busy && s.busy && q("progress") && page === ui.page &&
          previous.mode === s.mode && previous.polling === s.polling &&
          JSON.stringify(previous.orders) === JSON.stringify(s.orders)) {
        q("progress").textContent = s.progress || "Working…";
        schedule();
      } else redraw();
    }
  }

  function act(name) {
    const s = ui.state;
    if (name === "simple") { setTab("mosaic"); return; }
    if (offline) return;
    if (name === "refresh") return request();
    if (name.startsWith("area-")) {
      const index = Number(name.slice(5));
      ui.search = {bbox: Object.values(areas)[index], start: index === 0 ? "2025-01-01" : day(730), end: day(0)};
    } else if (name.startsWith("layer-")) {
      ui.editor.selected = Number(name.slice(6));
    } else if (name === "clear-set") ui.selected.clear();
    else if (name === "review" && canOrder()) ui.page = "review";
    else if (name === "resume-review") {
      ui.selected = new Set(s.orders.map(o => o.outcome));
      if (canOrder()) ui.page = "review";
      else { ui.page = "discover"; toast("Check the original three outcomes before resuming.", true); }
    } else if (name === "submit" && ui.page === "review" && canOrder()) {
      const payload = orderRequest(s, ui.selected, q("confirm")?.value);
      if (payload && hasAccess(s)) return request("submit", {...payload, access: launchKey});
    } else if ((name === "search" || name === "scan") && canSearch(s)) {
      if (name === "scan" && s.can_scan !== true) return;
      try { return request(name, name === "scan" ? parseDates(ui.search) : parseSearch(ui.search)); }
      catch (e) { toast(e.message, true); return; }
    } else if (name === "windows" && ui.page === "review" && s.can_register_chips) {
      const assets = matchingChips(chosen(s, ui.selected), S.assets.values());
      if (assets) return request("windows", {assets});
    } else if (name === "terrain" && s.can_fetch_terrain && ui.page === "prepare" && s.mode === "archive") {
      return request("terrain", {download: true});
    } else if (name === "ortho" || name === "mosaic") {
      const payload = name === "ortho" ? buildTerrain(ui.terrain, s.dems) : buildMosaic(ui.editor);
      if (payload) return request(name, payload);
    } else if (["sync", "local", "demo", "pause"].includes(name)) return request(name);
    else if (pages(s).some(p => p[0] === name && p[2])) ui.page = name;
    else return;
    redraw();
  }

  if (typeof window === "undefined" && typeof module === "object") {
    module.exports = {matchingChips, cachedThumbnail, orderRequest, canSearch, parseDates, parseSearch, buildTerrain, commonGrid, editorState, buildMosaic};
    return;
  }

  window.renderL1C = () => {
    const entering = !q("root");
    $("#workspace").innerHTML = head("L1C mosaic", "Order whole strips, correct terrain displacement and blend three captures into an RGB GeoTIFF.") +
      '<div id="l1c-root"></div>';
    const root = q("root");
    root.onclick = e => {
      const b = e.target.closest("[data-l1c]");
      if (b && !b.disabled && !b.onclick) act(b.dataset.l1c);
    };
    redraw();
    if (entering && !offline) request();
  };
  window.addEventListener("resize", () => { if (q("footprints")) drawStripMap(ui.state); });
})();
