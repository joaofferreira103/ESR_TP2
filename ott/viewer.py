"""Visualizador do overlay (python3 -m ott.viewer): grafo dos nós, custo de cada aresta e árvore de cada fluxo,
e o buffer de reprodução dos clientes em tempo real (barra no nó e gráfico dos últimos VIEWER_HISTORY s).

Não fala com os nós pela rede: lê os ficheiros logs/estado/<ID>.json que cada nó escreve (ott.snapshot)
e serve, só em localhost, uma página que os desenha e se atualiza sozinha de segundo a segundo.
As posições dos nós vêm da topologia do CORE (topologias/*.xml), através do "core_node" da configuração.

Uso (na VM, a partir da raiz do projeto, fora dos nós do CORE):
    python3 -m ott.viewer [--config configs/core_arvores.json] [--topology topologias/topologia_ott.xml]
e abrir http://localhost:8080 no browser da VM.
"""

import argparse
import collections
import glob
import json
import os
import time
import xml.etree.ElementTree as ET
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from ott import config


def load_layout(config_path, topology_path):
    """Devolve (posições {id: [x, y]}, arestas estáticas [[a, b]]) a partir da configuração e da
    topologia do CORE. Sem topologia (ou sem o nó nela), o nó fica sem posição e a página distribui-o."""
    with open(config_path, encoding="utf-8") as f:
        nodes = json.load(f)["nodes"]
    coords = {}
    if topology_path and os.path.exists(topology_path):
        for device in ET.parse(topology_path).getroot().iter("device"):
            position = device.find("position")
            if position is not None:
                coords[device.get("name")] = [float(position.get("x")), float(position.get("y"))]
    positions = {nid: coords[n["core_node"]] for nid, n in nodes.items() if n.get("core_node") in coords}
    edges = sorted({tuple(sorted((nid, other))) for nid, n in nodes.items() for other in n.get("neighbors", [])})
    return positions, [list(e) for e in edges], sorted(nodes)


def collect(directory, now=None):
    """Lê os <ID>.json da pasta. Cada estado ganha "age" (segundos desde a escrita). Ficheiros a meio
    ou inválidos são ignorados nesta leitura (a seguinte apanha-os)."""
    now = time.time() if now is None else now
    states = {}
    for path in glob.glob(os.path.join(directory, "*.json")):
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
            data["age"] = round(now - data["time"], 1)
            states[data["id"]] = data
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return states


class Viewer:
    def __init__(self, config_path, topology_path, directory):
        self.positions, self.static_edges, self.ids = load_layout(config_path, topology_path)
        self.directory = directory
        # Histórico do buffer de cada cliente, guardado aqui (e não nos nós nem na página): os nós só
        # escrevem o estado atual, e um reload da página não perde o gráfico
        self.history = {}

    def state(self, now=None):
        now = time.time() if now is None else now
        nodes = collect(self.directory, now)
        self._record(nodes, now)
        return {"positions": self.positions, "static_edges": self.static_edges, "ids": self.ids,
                "stale": config.SNAPSHOT_STALE, "history_s": config.VIEWER_HISTORY, "nodes": nodes,
                "history": {nid: list(h) for nid, h in self.history.items()}}

    def _record(self, nodes, now):
        """Junta ao histórico cada estado novo de um cliente: [instante, buffer, mín., máx., estado, fluxo]."""
        for nid, s in nodes.items():
            c = s.get("client")
            if not c or not c.get("flow"):
                continue
            h = self.history.setdefault(nid, collections.deque())
            if h and h[-1][0] >= s["time"]:
                continue        # o nó ainda não escreveu um estado novo
            h.append([s["time"], c["buffer"], c["buffer_min"], c["buffer_max"], c["state"], c["flow"]])
        for h in self.history.values():
            while h and now - h[0][0] > config.VIEWER_HISTORY:
                h.popleft()


def make_handler(viewer):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path.startswith("/estado.json"):
                body, kind = json.dumps(viewer.state(), ensure_ascii=False).encode("utf-8"), "application/json"
            elif self.path in ("/", "/index.html"):
                body, kind = PAGE.encode("utf-8"), "text/html; charset=utf-8"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass    # sem uma linha por pedido (a página pede o estado a cada segundo)

    return Handler


def main():
    parser = argparse.ArgumentParser(description="Visualizador do overlay OTT (lê logs/estado/*.json)")
    parser.add_argument("--config", default=os.environ.get("CONFIG", "configs/core_ott.json"),
                        help="topologia do overlay (por omissão $CONFIG ou configs/core_ott.json)")
    parser.add_argument("--topology", default="topologias/topologia_ott.xml", help="topologia do CORE (posições)")
    parser.add_argument("--dir", default=config.SNAPSHOT_DIR, help="pasta dos estados dos nós")
    parser.add_argument("--port", type=int, default=config.VIEWER_PORT)
    args = parser.parse_args()
    viewer = Viewer(args.config, args.topology, args.dir)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(viewer))
    print(f"visualizador em http://localhost:{args.port} (a ler {args.dir}/*.json; Ctrl+C termina)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


PAGE = r"""<!doctype html>
<html lang="pt">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Overlay OTT</title>
<style>
  :root {
    --bg: #f6f7f9; --panel: #ffffff; --text: #1d2430; --muted: #6b7280; --line: #e3e6ea;
    --edge: #b8bec7; --edge-missing: #dde1e6; --dynamic: #d97706;
    --tree: #2563eb; --origin: #93b4f5; --node: #ffffff; --node-stroke: #475569;
    --down: #eef0f3; --down-stroke: #dc2626; --server: #059669; --client: #7c3aed;
    --buf-ok: #16a34a; --buf-low: #d97706; --buf-bad: #dc2626; --buf-track: #e5e7eb;
  }
  * { box-sizing: border-box; }
  body { margin: 0; background: var(--bg); color: var(--text);
         font: 14px/1.4 system-ui, -apple-system, "Segoe UI", Ubuntu, sans-serif; }
  header { display: flex; flex-wrap: wrap; gap: 16px; align-items: center; padding: 10px 16px;
           background: var(--panel); border-bottom: 1px solid var(--line); }
  header h1 { font-size: 16px; margin: 0 8px 0 0; }
  header label { display: flex; gap: 6px; align-items: center; color: var(--muted); }
  select { font: inherit; padding: 3px 6px; }
  #status { margin-left: auto; color: var(--muted); font-variant-numeric: tabular-nums; }
  main { display: grid; grid-template-columns: minmax(0, 1fr) 340px; height: calc(100vh - 50px); }
  svg { width: 100%; height: 100%; display: block; }
  aside { background: var(--panel); border-left: 1px solid var(--line); padding: 12px 14px; overflow: auto; }
  aside h2 { font-size: 15px; margin: 4px 0 8px; }
  aside h3 { font-size: 13px; margin: 14px 0 4px; color: var(--muted); font-weight: 600; }
  table { border-collapse: collapse; width: 100%; font-size: 12.5px; font-variant-numeric: tabular-nums; }
  th, td { text-align: left; padding: 3px 4px; border-bottom: 1px solid var(--line); }
  th { color: var(--muted); font-weight: 600; }
  .legend { display: grid; gap: 5px; font-size: 12.5px; color: var(--muted); }
  .legend span { display: inline-block; width: 26px; height: 0; vertical-align: middle; margin-right: 6px; }
  .hint { color: var(--muted); font-size: 12.5px; }
  .edge-label { font-size: 11px; fill: var(--text); paint-order: stroke; stroke: var(--bg); stroke-width: 4px;
                font-variant-numeric: tabular-nums; }
  .node-label { font-size: 13px; font-weight: 600; text-anchor: middle; dominant-baseline: central; pointer-events: none; }
  .node-sub { font-size: 11px; fill: var(--muted); text-anchor: middle; paint-order: stroke; stroke: var(--bg);
              stroke-width: 4px; pointer-events: none; }
  .node { cursor: pointer; }
  .buf-label { font-size: 10px; fill: var(--muted); font-variant-numeric: tabular-nums; pointer-events: none; }
  .chart text { font-size: 10px; fill: var(--muted); font-variant-numeric: tabular-nums; }
  .qoe td:first-child { color: var(--muted); }
  @media (max-width: 800px) { main { grid-template-columns: 1fr; height: auto; } svg { height: 70vh; } }
</style>
</head>
<body>
<header>
  <h1>Overlay OTT</h1>
  <label>Fluxo <select id="flow"></select></label>
  <label><input type="checkbox" id="origins" checked> Origens das rotas inativas</label>
  <label><input type="checkbox" id="labels" checked> Custos</label>
  <span id="status">a carregar…</span>
</header>
<main>
  <svg id="graph" viewBox="0 0 1000 700">
    <defs>
      <marker id="arrow-tree" viewBox="0 0 10 10" refX="8" refY="5" markerUnits="userSpaceOnUse" markerWidth="14" markerHeight="14" orient="auto">
        <path d="M0,0 L10,5 L0,10 z" fill="#2563eb"/></marker>
      <marker id="arrow-origin" viewBox="0 0 10 10" refX="8" refY="5" markerUnits="userSpaceOnUse" markerWidth="10" markerHeight="10" orient="auto">
        <path d="M0,0 L10,5 L0,10 z" fill="#93b4f5"/></marker>
    </defs>
    <g id="edges"></g><g id="overlay"></g><g id="labels-g"></g><g id="nodes"></g>
  </svg>
  <aside>
    <div id="details"><p class="hint">Clica num nó para ver os vizinhos, as métricas e as rotas.</p></div>
    <h3>Legenda</h3>
    <div class="legend">
      <div><span style="border-top:2px solid var(--edge)"></span>ligação overlay (estática)</div>
      <div><span style="border-top:2px dashed var(--dynamic)"></span>aresta dinâmica (reparação)</div>
      <div><span style="border-top:2px dotted var(--edge-missing)"></span>vizinho do ficheiro sem ligação</div>
      <div><span style="border-top:5px solid var(--tree)"></span>árvore ativa do fluxo (pai → Destino)</div>
      <div><span style="border-top:2px dashed var(--origin)"></span>Origem de uma rota inativa</div>
      <div>número junto a um nó = custo (ms) do link medido por esse nó, no sentido vizinho → nó</div>
      <div>verde = servidor do fluxo, roxo = cliente local, cinzento com contorno vermelho = em baixo</div>
      <div>barra por baixo de um cliente = buffer de reprodução (quadros): verde a reproduzir, laranja abaixo de metade do alvo, vermelho vazio ou a encher; o traço marca o alvo</div>
    </div>
  </aside>
</main>
<script>
const R = 22, NS = "http://www.w3.org/2000/svg";
let data = null, selected = null;
const $ = id => document.getElementById(id);
const store = { get(k) { try { return localStorage.getItem(k); } catch (e) { return null; } },
                set(k, v) { try { localStorage.setItem(k, v); } catch (e) {} } };

function el(tag, attrs, parent, text) {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (text !== undefined) e.textContent = text;
  parent.appendChild(e);
  return e;
}
const alive = id => { const s = data.nodes[id]; return s && !s.stopped && s.age <= data.stale; };
const fmt = (v, unit = "") => v === null || v === undefined ? "-" : `${v}${unit}`;

function layout() {
  // Posições do CORE escaladas para a caixa 1000x700; nós sem posição num círculo
  const ids = [...new Set([...data.ids, ...Object.keys(data.nodes)])].sort();
  const known = ids.filter(id => data.positions[id]);
  const pts = {};
  if (known.length) {
    const xs = known.map(id => data.positions[id][0]), ys = known.map(id => data.positions[id][1]);
    const [x0, x1, y0, y1] = [Math.min(...xs), Math.max(...xs), Math.min(...ys), Math.max(...ys)];
    const s = Math.min(880 / Math.max(x1 - x0, 1), 580 / Math.max(y1 - y0, 1));
    const ox = (1000 - (x1 - x0) * s) / 2, oy = (700 - (y1 - y0) * s) / 2;
    for (const id of known) pts[id] = [ox + (data.positions[id][0] - x0) * s, oy + (data.positions[id][1] - y0) * s];
  }
  const rest = ids.filter(id => !pts[id]);
  rest.forEach((id, i) => { const a = 2 * Math.PI * i / rest.length;
    pts[id] = [500 + 300 * Math.cos(a), 350 + 260 * Math.sin(a)]; });
  return pts;
}

function trimmed(p, q, ra, rb) {
  const dx = q[0] - p[0], dy = q[1] - p[1], d = Math.hypot(dx, dy) || 1;
  return [p[0] + dx / d * ra, p[1] + dy / d * ra, q[0] - dx / d * rb, q[1] - dy / d * rb];
}

function flows() {
  const all = new Set();
  for (const s of Object.values(data.nodes)) Object.keys(s.routes || {}).forEach(f => all.add(f));
  return [...all].sort();
}

function render() {
  const pts = layout(), flow = $("flow").value;
  const [gEdges, gOver, gLabels, gNodes] = ["edges", "overlay", "labels-g", "nodes"].map(id => $(id));
  [gEdges, gOver, gLabels, gNodes].forEach(g => g.replaceChildren());

  // Ligações "up" vistas pelos nós vivos; custo medido em cada extremo
  const edges = {};
  for (const [id, s] of Object.entries(data.nodes)) {
    if (!alive(id)) continue;
    for (const n of s.neighbors) {
      if (n.status !== "up") continue;
      const key = [id, n.id].sort().join("|");
      const e = edges[key] || (edges[key] = { a: [id, n.id].sort()[0], b: [id, n.id].sort()[1], dynamic: false, cost: {} });
      e.dynamic = e.dynamic || n.dynamic;
      if (s.links[n.id]) e.cost[id] = s.links[n.id];
    }
  }
  for (const [a, b] of data.static_edges) {
    if (edges[[a, b].join("|")] || !pts[a] || !pts[b]) continue;
    const [x1, y1, x2, y2] = trimmed(pts[a], pts[b], R, R);
    el("line", { x1, y1, x2, y2, stroke: "var(--edge-missing)", "stroke-width": 2, "stroke-dasharray": "2 5" }, gEdges);
  }
  for (const e of Object.values(edges)) {
    const [x1, y1, x2, y2] = trimmed(pts[e.a], pts[e.b], R, R);
    // Um extremo em baixo: a aresta ainda aparece no outro até ele dar pela falha (até 3 s)
    el("line", { x1, y1, x2, y2, stroke: e.dynamic ? "var(--dynamic)" : "var(--edge)", "stroke-width": 2,
                 "stroke-dasharray": e.dynamic ? "7 5" : "", opacity: alive(e.a) && alive(e.b) ? 1 : 0.35 }, gEdges);
    if (!$("labels").checked) continue;
    for (const [end, other] of [[e.a, e.b], [e.b, e.a]]) {
      const m = e.cost[end]; if (!m || m.cost_ms === null) continue;
      // Junto ao nó que mediu (30% da aresta), afastado 11 px da linha para não ficar por cima dela
      const p = pts[end], q = pts[other], t = 0.3, d = Math.hypot(q[0] - p[0], q[1] - p[1]) || 1;
      const nx = -(q[1] - p[1]) / d, ny = (q[0] - p[0]) / d;
      const x = p[0] + (q[0] - p[0]) * t + nx * 11, y = p[1] + (q[1] - p[1]) * t + ny * 11;
      const label = el("text", { x, y, class: "edge-label", "text-anchor": "middle", "dominant-baseline": "central" },
                       gLabels, m.cost_ms.toFixed(1));
      el("title", {}, label, `${other} → ${end}: custo ${m.cost_ms} ms, srtt ${fmt(m.srtt_ms, " ms")}, ` +
         `rttvar ${fmt(m.rttvar_ms, " ms")}, perda ${(m.loss * 100).toFixed(1)}%, capacidade ${fmt(m.capacity_mbps, " Mbit/s")}`);
    }
  }

  // Árvore do fluxo escolhido (pai -> Destino) e Origens das rotas inativas
  const treeEdges = new Set();
  for (const [id, s] of Object.entries(data.nodes)) {
    const r = alive(id) && s.routes[flow]; if (!r || r.state !== "active") continue;
    for (const d of r.destinations) {
      if (d === "local" || !pts[d]) continue;
      treeEdges.add(`${id}|${d}`);
      const [x1, y1, x2, y2] = trimmed(pts[id], pts[d], R + 2, R + 4);
      el("line", { x1, y1, x2, y2, stroke: "var(--tree)", "stroke-width": 5, "stroke-linecap": "round",
                   "marker-end": "url(#arrow-tree)" }, gOver);
    }
  }
  if ($("origins").checked) {
    for (const [id, s] of Object.entries(data.nodes)) {
      const r = alive(id) && s.routes[flow]; if (!r || !r.upstream || !pts[r.upstream]) continue;
      if (treeEdges.has(`${r.upstream}|${id}`)) continue;
      const [x1, y1, x2, y2] = trimmed(pts[r.upstream], pts[id], R + 2, R + 4);
      el("line", { x1, y1, x2, y2, stroke: "var(--origin)", "stroke-width": 2, "stroke-dasharray": "5 4",
                   "marker-end": "url(#arrow-origin)" }, gOver);
    }
  }

  // Nós
  const server = flow.split("/")[0];
  for (const [id, [x, y]] of Object.entries(pts)) {
    const s = data.nodes[id], up = alive(id), r = s && s.routes[flow];
    const isServer = id === server && s && s.server, isClient = s && (s.wanted || []).includes(flow);
    const g = el("g", { class: "node" }, gNodes);
    g.addEventListener("click", () => { selected = id; details(); });
    if (isServer || isClient)
      el("circle", { cx: x, cy: y, r: R + 5, fill: "none", "stroke-width": 3,
                     stroke: isServer ? "var(--server)" : "var(--client)" }, g);
    el("circle", { cx: x, cy: y, r: R, fill: up ? "var(--node)" : "var(--down)",
                   stroke: up ? (selected === id ? "var(--tree)" : "var(--node-stroke)") : "var(--down-stroke)",
                   "stroke-width": selected === id ? 3 : 2 }, g);
    el("text", { x, y, class: "node-label", fill: up ? "var(--text)" : "var(--muted)" }, g, id);
    let sub = !s ? "sem estado" : s.stopped ? "parado" : !up ? `sem notícias há ${s.age.toFixed(0)} s`
            : isServer ? "servidor" : r ? `${r.cost_ms} ms · ${r.hops} saltos` : "sem rota";
    el("text", { x, y: y + R + 16, class: "node-sub" }, g, sub);
    if (up && s.client && s.client.flow) bufferBar(g, x, y + R + 26, s.client);
  }
}

// Cor do buffer: vermelho sem reproduzir (vazio ou a encher), laranja abaixo de metade do alvo, verde
function bufferColor(c) {
  if (c.state !== "a reproduzir") return "var(--buf-bad)";
  return c.buffer < c.target / 2 ? "var(--buf-low)" : "var(--buf-ok)";
}

function bufferBar(g, x, y, c) {
  const W = 50, H = 7, x0 = x - W / 2, frac = v => Math.min(v / c.limit, 1);
  el("rect", { x: x0, y, width: W, height: H, rx: 2, fill: "var(--buf-track)" }, g);
  el("rect", { x: x0, y, width: W * frac(c.buffer), height: H, rx: 2, fill: bufferColor(c) }, g);
  const tx = x0 + W * frac(c.target);
  el("line", { x1: tx, y1: y - 2, x2: tx, y2: y + H + 2, stroke: "var(--text)", "stroke-width": 1 }, g);
  el("text", { x: x0 + W + 4, y: y + H - 0.5, class: "buf-label" }, g, `${c.buffer}`);
  el("title", {}, g, `${c.flow}: ${c.state}, buffer ${c.buffer} quadros (mín. ${c.buffer_min}, máx. ${c.buffer_max} ` +
     `no último segundo), interrupções ${c.interruptions}, perda ${c.loss_pct}%`);
}

// Gráfico do buffer nos últimos history_s segundos: faixa = mín./máx. em cada segundo, linha = valor
// lido, fundo vermelho = sem reproduzir, traço = alvo, pontilhado = limite (acima dele corta-se)
function bufferChart(id, c) {
  const h = (data.history[id] || []).filter(p => p[5] === c.flow);
  const W = 310, H = 120, L = 24, B = 16, T = 6, now = Date.now() / 1000, span = data.history_s;
  const ymax = Math.max(c.limit + 1, ...h.map(p => p[3]));
  const X = t => L + (W - L - 4) * (1 - (now - t) / span), Y = v => T + (H - T - B) * (1 - v / ymax);
  const svg = document.createElementNS(NS, "svg");
  svg.setAttribute("viewBox", `0 0 ${W} ${H}`); svg.setAttribute("class", "chart"); svg.style.width = "100%";
  el("rect", { x: L, y: T, width: W - L - 4, height: H - T - B, fill: "#fafafa", stroke: "var(--line)" }, svg);
  h.forEach((p, i) => {
    if (p[4] === "a reproduzir") return;
    const x1 = Math.max(X(i ? h[i - 1][0] : p[0] - 1), L);
    el("rect", { x: x1, y: T, width: Math.max(X(p[0]) - x1, 2), height: H - T - B, fill: "#fee2e2" }, svg);
  });
  if (h.length > 1) {
    const band = h.map(p => `${X(p[0])},${Y(p[3])}`).concat(h.slice().reverse().map(p => `${X(p[0])},${Y(p[2])}`));
    el("polygon", { points: band.join(" "), fill: "#bbf7d0", opacity: 0.8 }, svg);
    el("polyline", { points: h.map(p => `${X(p[0])},${Y(p[1])}`).join(" "), fill: "none",
                     stroke: "var(--buf-ok)", "stroke-width": 2 }, svg);
  }
  for (const [v, dash, label] of [[c.target, "4 3", "alvo"], [c.limit, "1 3", "limite"]]) {
    el("line", { x1: L, x2: W - 4, y1: Y(v), y2: Y(v), stroke: "var(--muted)", "stroke-dasharray": dash }, svg);
    el("text", { x: W - 6, y: Y(v) - 3, "text-anchor": "end" }, svg, label);
  }
  for (const v of [0, c.target, ymax]) el("text", { x: L - 4, y: Y(v) + 3, "text-anchor": "end" }, svg, v);
  el("text", { x: L, y: H - 3 }, svg, `-${span} s`);
  el("text", { x: W - 4, y: H - 3, "text-anchor": "end" }, svg, "agora");
  return svg;
}

function details() {
  const box = $("details"), s = selected && data.nodes[selected];
  if (!s) { box.innerHTML = '<p class="hint">Clica num nó para ver os vizinhos, as métricas e as rotas.</p>'; return; }
  const esc = t => String(t).replace(/[&<>]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" })[c]);
  let h = `<h2>${esc(s.id)}</h2><p class="hint">${s.stopped ? "parado" : alive(s.id) ? "ativo" : "sem notícias"} · ` +
          `estado de há ${s.age.toFixed(1)} s${s.server ? " · servidor de " + esc(s.server.join(", ")) : ""}` +
          `${s.wanted.length ? " · cliente de " + esc(s.wanted.join(", ")) : ""}</p>`;
  h += "<h3>Vizinhos (custo do link vizinho → este nó)</h3><table><tr><th>vizinho</th><th>tipo</th><th>srtt</th><th>rttvar</th><th>perda</th><th>cap.</th><th>custo</th></tr>";
  for (const n of s.neighbors) {
    const m = s.links[n.id] || {};
    h += `<tr><td>${esc(n.id)}${n.status !== "up" ? " (" + esc(n.status) + ")" : ""}</td><td>${n.dynamic ? "dinâmica" : "estática"}</td>` +
         `<td>${fmt(m.srtt_ms)}</td><td>${fmt(m.rttvar_ms)}</td><td>${m.loss === undefined ? "-" : (m.loss * 100).toFixed(1) + "%"}</td>` +
         `<td>${fmt(m.capacity_mbps)}</td><td><b>${fmt(m.cost_ms)}</b></td></tr>`;
  }
  h += "</table><h3>Rotas</h3><table><tr><th>fluxo</th><th>Origem</th><th>custo</th><th>Destinos</th><th>estado</th></tr>";
  for (const [f, r] of Object.entries(s.routes))
    h += `<tr><td>${esc(f)}</td><td>${esc(r.upstream || "(local)")}</td><td>${fmt(r.cost_ms)}</td>` +
         `<td>${esc(r.destinations.join(", ") || "-")}</td><td>${r.state === "active" ? "ativa" : "inativa"}</td></tr>`;
  h += "</table>";
  const c = s.client;
  if (c && c.flow) {
    h += `<h3>Cliente: ${esc(c.flow)} (${esc(c.state)})</h3><div id="chart"></div>` +
         `<table class="qoe"><tr><td>buffer</td><td>${c.buffer} quadros (alvo ${c.target}, limite ${c.limit}; ` +
         `último segundo ${c.buffer_min} a ${c.buffer_max})</td></tr>` +
         `<tr><td>perda</td><td>${c.loss_pct}% (${c.lost} quadros)</td></tr>` +
         `<tr><td>jitter</td><td>${c.jitter_ms} ms</td></tr>` +
         `<tr><td>1.º quadro</td><td>${fmt(c.first_frame_ms, " ms")}</td></tr>` +
         `<tr><td>interrupções</td><td>${c.interruptions} (total ${c.interrupted_ms} ms, máx. ${c.longest_interruption_ms} ms)</td></tr>` +
         `<tr><td>quadros</td><td>mostrados ${c.shown}, congelados ${c.frozen}, atrasados ${c.late}, saltados ${c.skipped}</td></tr></table>`;
  }
  box.innerHTML = h;
  if (c && c.flow) $("chart").appendChild(bufferChart(s.id, c));
}

async function refresh() {
  try {
    const res = await fetch("estado.json", { cache: "no-store" });
    data = await res.json();
    const sel = $("flow"), list = flows(), want = sel.value || store.get("flow");
    sel.replaceChildren(...(list.length ? list : ["(nenhum fluxo)"]).map(f => new Option(f, f)));
    if (list.includes(want)) sel.value = want;
    const ids = Object.keys(data.nodes), n = ids.filter(alive).length;
    $("status").textContent = `${n} de ${data.ids.length} nós ativos · ${new Date().toLocaleTimeString()}`;
    render(); details();
  } catch (e) {
    $("status").textContent = "sem resposta do visualizador (python3 -m ott.viewer está a correr?)";
  }
}
$("flow").addEventListener("change", () => { store.set("flow", $("flow").value); render(); });
$("origins").addEventListener("change", render);
$("labels").addEventListener("change", render);
refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>
"""


if __name__ == "__main__":
    main()
