"""Estado do nó em JSON, para o visualizador (ott.viewer).

Cada nó escreve logs/estado/<ID>.json de SNAPSHOT_INTERVAL em SNAPSHOT_INTERVAL. Não passa nada pela
rede: o visualizador lê os ficheiros de todos os nós (no CORE, os nós partilham o sistema de ficheiros
da VM). Só se serializa o que o nó já guarda: vizinhos, métricas e custo de cada link, rotas e árvore,
e, nos clientes, o estado do leitor (buffer e QoE, ClientService.snapshot).
"""

import json
import os
import time

from ott import config
from ott.cost import link_cost

BITS_PER_MBIT = 1_000_000


def _round(value, digits=2):
    return None if value is None else round(value, digits)


def build_snapshot(state, stopped=False, now=None, client=None):
    """Dicionário com o estado do nó. Chamar SEM o lock (adquire-o aqui). client: ClientService, nos clientes."""
    now = time.monotonic() if now is None else now
    with state.lock:
        table = state.routing
        neighbors = [{"id": n.id, "status": n.status, "static": n.static, "dynamic": n.dynamic}
                     for n in sorted(state.neighbors.values(), key=lambda n: n.id)]
        links = {}
        for neighbor_id, metrics in sorted(state.link_metrics.items()):
            s = metrics.snapshot(now)
            links[neighbor_id] = {
                "srtt_ms": _round(s["srtt"]), "rttvar_ms": _round(s["rttvar"]),
                "loss": _round(s["loss"], 3), "samples": s["samples"],
                "capacity_mbps": None if s["capacity"] is None else round(s["capacity"] / BITS_PER_MBIT, 2),
                # Custo do link vizinho -> este nó, o que entra nas rotas (como o anúncio recebido dele)
                "cost_ms": _round(link_cost(metrics, now=now)),
            }
        routes = {flow: {"server": r["server"], "upstream": r["upstream"], "cost_ms": _round(r["cost"]),
                         "hops": r["hops"], "state": r["state"], "destinations": sorted(r["destinations"])}
                  for flow, r in sorted(table.routes.items())}
        data = {
            "id": state.node_id,
            "time": time.time(),          # relógio de parede: comparável entre processos da mesma VM
            "stopped": stopped,
            "server": None if table.local is None else table.local["streams"],
            "wanted": sorted(table.wanted),
            "neighbors": neighbors,
            "links": links,
            "routes": routes,
        }
    # Fora do lock global: o leitor tem o seu próprio lock
    data["client"] = None if client is None else client.snapshot()
    return data


def write_snapshot(data, directory=config.SNAPSHOT_DIR):
    """Escreve <directory>/<id>.json de forma atómica (ficheiro temporário + os.replace), para o
    visualizador nunca ler um ficheiro a meio. Se a pasta partilhada não deixar substituir, escreve direto."""
    os.makedirs(directory, exist_ok=True)
    path = os.path.join(directory, f"{data['id']}.json")
    tmp = f"{path}.tmp"
    text = json.dumps(data, ensure_ascii=False)
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    try:
        os.replace(tmp, path)
    except OSError:
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
        os.remove(tmp)
    return path
