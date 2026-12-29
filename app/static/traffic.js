/* Pagina del dispositivo: traffico in tempo reale. I dati sono contatori del broker
 * (GET /api/devices/<id>/traffic): leggerli non genera traffico verso l'in-out. */
(function () {
  "use strict";
  const box = document.getElementById("traffic");
  if (!box) return;
  const $ = (id) => document.getElementById(id);
  const chart = $("traffic-chart"), svg = chart.querySelector("svg"), tip = chart.querySelector(".traffic-tip");
  const KINDS = [["pesate", "Pesate"], ["web", "Pagine, API e stato macchina"], ["ws", "Websocket"], ["ssh", "SSH e file"]];
  const HEIGHT = 180, LEFT = 74, RIGHT = 10, TOP = 10, BOTTOM = 22;
  let series = [], hoverX = null;

  const number = (n, digits) => n.toLocaleString("it-IT", { maximumFractionDigits: digits });
  const kb = (n) => n >= 1048576 ? `${number(n / 1048576, 1)} MB` : `${number(n / 1024, n < 10240 ? 1 : 0)} KB`;
  const rate = (n) => `${kb(n)}/s`;
  // Le linee si vendono in kbit/s e Mbit/s
  const bits = (n) => n * 8 >= 1e6 ? `${number(n * 8 / 1e6, 1)} Mbit/s` : `${number(n * 8 / 1e3, 0)} kbit/s`;

  function scaleMax(max) {
    let top = 1024;
    while (top < max) top *= 2;
    return top;
  }

  function draw() {
    const width = chart.clientWidth, n = series.length;
    if (!width || !n) return;
    const top = scaleMax(Math.max(...series.flat()));
    const x = (i) => LEFT + (width - LEFT - RIGHT) * i / (n - 1);
    const y = (v) => TOP + (HEIGHT - TOP - BOTTOM) * (1 - v / top);
    const path = (k) => series.map((p, i) => `${i ? "L" : "M"}${x(i).toFixed(1)},${y(p[k]).toFixed(1)}`).join("");
    let out = "";
    for (const v of [0, top / 2, top]) {
      out += `<line class="grid" x1="${LEFT}" x2="${width - RIGHT}" y1="${y(v)}" y2="${y(v)}"/>`
        + `<text x="${LEFT - 8}" y="${y(v) + 4}" text-anchor="end">${v ? rate(v) : "0"}</text>`;
    }
    out += `<text x="${LEFT}" y="${HEIGHT - 4}">2 min fa</text>`
      + `<text x="${x((n - 1) / 2)}" y="${HEIGHT - 4}" text-anchor="middle">1 min fa</text>`
      + `<text x="${width - RIGHT}" y="${HEIGHT - 4}" text-anchor="end">adesso</text>`
      + `<path class="down" d="${path(1)}"/><path class="up" d="${path(0)}"/>`;
    tip.hidden = hoverX === null;
    if (hoverX !== null) {
      const i = Math.max(0, Math.min(n - 1, Math.round((hoverX - LEFT) / (width - LEFT - RIGHT) * (n - 1))));
      out += `<line class="cross" x1="${x(i)}" x2="${x(i)}" y1="${TOP}" y2="${HEIGHT - BOTTOM}"/>`;
      tip.innerHTML = `<div class="muted">${n - i} s fa</div>`
        + `<div><span class="line-key up"></span><b>${rate(series[i][0])}</b> inviati</div>`
        + `<div><span class="line-key down"></span><b>${rate(series[i][1])}</b> ricevuti</div>`;
      const w = tip.offsetWidth;
      tip.style.left = `${x(i) + 12 + w > width ? x(i) - 12 - w : x(i) + 12}px`;
    }
    svg.innerHTML = out;
  }

  function show(d) {
    const sum = (i) => KINDS.reduce((s, [k]) => s + d.rate[k][i], 0);
    $("traffic-up").textContent = rate(sum(0));
    $("traffic-up-bit").textContent = bits(sum(0));
    $("traffic-down").textContent = rate(sum(1));
    $("traffic-down-bit").textContent = bits(sum(1));
    $("traffic-rows").innerHTML = KINDS.map(([k, label]) => {
      const r = d.rate[k], h = d.hour[k];
      return `<tr><td>${label}</td>` + [rate(r[0]), rate(r[1]), number(r[2] + r[3], 1), kb(h[0]), kb(h[1])]
        .map((v) => `<td class="num nowrap">${v}</td>`).join("") + "</tr>";
    }).join("");
    const all = (i) => KINDS.reduce((s, [k]) => s + d.total[k][i], 0);
    $("traffic-since").textContent =
      `Dal ${new Date(d.since).toLocaleString("it-IT")}: ${kb(all(0))} inviati, ${kb(all(1))} ricevuti.`;
    state(d.online ? "in tempo reale" : "in-out non collegato", d.online ? "ok" : "");
    series = d.series;
    draw();
  }

  function state(text, cls) {
    $("traffic-state").textContent = text;
    $("traffic-state").className = `pill ${cls}`;
  }

  async function load() {
    if (!document.hidden) {
      try {
        const r = await fetch(box.dataset.url, { cache: "no-store", signal: AbortSignal.timeout(5000) });
        if (r.status === 401) { location.href = "/login"; return; }
        if (!r.ok) throw new Error(`errore ${r.status}`);
        show(await r.json());
      } catch (e) { state("lettura non riuscita, riprovo…", "bad"); }
    }
    setTimeout(load, 1000);
  }

  chart.addEventListener("pointermove", (e) => { hoverX = e.clientX - chart.getBoundingClientRect().left; draw(); });
  chart.addEventListener("pointerleave", () => { hoverX = null; draw(); });
  window.addEventListener("resize", draw);
  load();
})();
