"""
Duas camadas, como em ott.metrics (LinkMetrics + ProbeService):
- RoutingTable: a lógica, pura. Não usa sockets, threads nem o relógio (os instantes vêm de fora),
  por isso as regras do flooding testam-se sem rede.
- RoutingService: liga a tabela aos handlers, ao scheduler, ao custo dos links e ao envio.

Um ANNOUNCE tem duas partes:
- server, epoch, seq: definidos pelo servidor e iguais em toda a rede; identificam a ronda.
- streams: {stream: {cost, hops, active, via}}, reescrito em cada salto: descreve a rota de QUEM ENVIA.
  Um nó nunca reencaminha a mensagem que recebeu: constrói a sua, com a sua própria rota.

Regras (ver decisoesTP.txt e as decisões D2, D3 e D6 da Fase 3):
- Ronda: compara-se o par (epoch, seq). Uma cópia de uma ronda mais antiga do que a última vista
  para esse servidor é ignorada. O epoch é o instante de arranque do servidor, por isso um servidor
  que reinicia (e volta ao seq 1) tem sempre uma ronda mais recente.
- Guardar (D2): qualquer cópia da ronda atual ou mais recente atualiza SEMPRE o candidato do vizinho,
  mesmo que seja pior. Assim a tabela tem sempre as alternativas, prontas para quando a melhor falhar.
- Origem: para cada fluxo, o candidato de menor custo, ignorando os que têm via == este nó
  (o caminho desse vizinho passa por este nó: usá-lo criava um ciclo).
- Reenviar (D3): o nó constrói o anúncio que faria (ronda + custo, saltos e via da SUA rota) e só o
  envia se for diferente do último que enviou para esse servidor. Dentro de uma ronda a rota de um nó
  só muda quando o custo baixa estritamente, e os custos são positivos: o flooding termina.

Pressuposto: as mensagens de controlo de cada vizinho chegam pela ordem em que foram enviadas
(garantia do transporte, ott.transport.base). Dentro da mesma ronda, a cópia mais recente de um
vizinho substitui a anterior; se chegassem trocadas, ficava guardada uma informação já ultrapassada.

Concorrência: todos os métodos da RoutingTable são chamados com o lock global adquirido.
"""

import math
import time
from collections import namedtuple

from ott import config
from ott.cost import link_cost
from ott.protocol import control
from ott.protocol.control import ProtocolError

FLOW_SEPARATOR = "/"

# Mudança da Origem de um fluxo (para o log). old/new_upstream são None quando a rota não existia / deixou de existir
RouteChange = namedtuple("RouteChange", ["flow", "old_upstream", "new_upstream", "cost"])
# Resultado de processar um ANNOUNCE: accepted (foi guardado), forward (anúncio a enviar aos
# outros vizinhos, ou None) e changes (lista de RouteChange)
AnnounceResult = namedtuple("AnnounceResult", ["accepted", "forward", "changes"])


def flow_name(server, stream):
    """Nome de um fluxo: o par (servidor, stream), ex.: "O1/filmeA"."""
    return f"{server}{FLOW_SEPARATOR}{stream}"


def _is_cost(value):
    """Número finito e não negativo (bool é um int em Python, por isso é excluído à parte)."""
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and value >= 0)


def _is_count(value):
    """Inteiro não negativo."""
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def parse_announce(msg):
    """Valida os campos próprios de um ANNOUNCE (os comuns, v/type/src, já foram validados).

    A mensagem vem de outro nó: nada é dado como certo (D9). Devolve (server, ronda, streams), com
    ronda = (epoch, seq) e streams = {stream: {"cost", "hops", "active", "via"}}.
    Lança ProtocolError se a mensagem for inválida.
    """
    server = msg.get("server")
    if not isinstance(server, str) or not server:
        raise ProtocolError("ANNOUNCE sem servidor válido")
    epoch, seq = msg.get("epoch"), msg.get("seq")
    if not _is_count(epoch) or not _is_count(seq):
        raise ProtocolError("ANNOUNCE com epoch/seq inválidos")
    streams = msg.get("streams")
    if not isinstance(streams, dict) or not streams:
        raise ProtocolError("ANNOUNCE sem streams")

    parsed = {}
    for stream, info in streams.items():
        # O nome do fluxo é "servidor/stream": uma stream com "/" tornava o nome ambíguo
        if not stream or FLOW_SEPARATOR in stream:
            raise ProtocolError(f"nome de stream inválido: {stream!r}")
        if not isinstance(info, dict):
            raise ProtocolError(f"stream {stream}: campos em falta")
        cost, hops, active, via = info.get("cost"), info.get("hops"), info.get("active"), info.get("via")
        if not _is_cost(cost) or not _is_count(hops) or not isinstance(active, bool):
            raise ProtocolError(f"stream {stream}: cost/hops/active inválidos")
        if via is not None and not isinstance(via, str):
            raise ProtocolError(f"stream {stream}: via inválido")
        parsed[stream] = {"cost": float(cost), "hops": hops, "active": active, "via": via}
    return server, (epoch, seq), parsed


class RoutingTable:
    """Tabela de candidatos e tabela de rotas de um nó. Classe pura: chamar com o lock global."""

    def __init__(self, node_id):
        self.node_id = node_id
        # Ronda (epoch, seq) mais recente vista de cada servidor
        self.rounds = {}
        # candidates[servidor][vizinho] = {"round", "last_seen",
        #     "streams": {stream: {"cost", "hops", "active", "via"}}}
        # o que cada vizinho anunciou, com o custo do link e o salto já somados (D7)
        self.candidates = {}
        # routes[fluxo] = {"server", "stream", "upstream", "cost", "hops", "destinations", "state"}
        # destinations e state são da Fase 4 (ativação): por agora, {} e "inactive"
        self.routes = {}
        # Último anúncio enviado para cada servidor (D3: só se envia um anúncio diferente deste)
        self.last_sent = {}
        # Se este nó for servidor: {"epoch", "seq", "streams": [nomes]}
        self.local = None

    # --- Papel servidor ---

    def set_local_server(self, epoch, streams):
        """Torna este nó servidor das streams dadas. epoch = instante de arranque em ms (D6)."""
        self.local = {"epoch": epoch, "seq": 0, "streams": sorted(streams)}

    def next_local_announce(self):
        """Ronda seguinte do servidor local: incrementa o seq e devolve o anúncio (custo 0, 0 saltos)."""
        self.local["seq"] += 1
        announce = {
            "server": self.node_id,
            "epoch": self.local["epoch"],
            "seq": self.local["seq"],
            "streams": {s: {"cost": 0.0, "hops": 0, "active": False, "via": None}
                        for s in self.local["streams"]},
        }
        self.last_sent[self.node_id] = announce
        return announce

    # --- Receção de anúncios ---

    def on_announce(self, neighbor_id, server, round_, streams, link_cost, now):
        """Processa um ANNOUNCE (já validado por parse_announce) recebido do vizinho neighbor_id.

        link_cost: custo atual do link vizinho -> este nó, em ms, somado já aqui (D7).
        Devolve AnnounceResult. Quem chama envia forward (se não for None) a todos os vizinhos
        exceto neighbor_id, e só depois de largar o lock.
        """
        if server == self.node_id:
            return AnnounceResult(False, None, [])      # o próprio anúncio, de volta pelo flooding
        latest = self.rounds.get(server)
        if latest is not None and round_ < latest:
            return AnnounceResult(False, None, [])      # ronda antiga: informação desatualizada
        if latest is None or round_ > latest:
            self.rounds[server] = round_

        # D2: guarda sempre, mesmo que seja pior que o melhor candidato
        self.candidates.setdefault(server, {})[neighbor_id] = {
            "round": round_,
            "last_seen": now,
            "streams": {s: {"cost": info["cost"] + link_cost, "hops": info["hops"] + 1,
                            "active": info["active"], "via": info["via"]}
                        for s, info in streams.items()},
        }
        changes = self._recompute(server)
        return AnnounceResult(True, self._announce_if_changed(server), changes)

    # --- Vizinhos e expiração ---

    def on_neighbor_down(self, neighbor_id):
        """Apaga os candidatos do vizinho que caiu e recalcula as Origens. Não gera anúncios (D8/D10):
        a ronda seguinte corrige os custos em toda a rede. Devolve a lista de RouteChange."""
        changes = []
        for server in list(self.candidates):
            if self.candidates[server].pop(neighbor_id, None) is not None:
                changes += self._recompute_or_forget(server)
        return changes

    def expire(self, now):
        """Apaga os candidatos sem atualização há mais de SERVER_EXPIRY. Um servidor sem candidatos
        sai da tabela: morreu ou ficou do outro lado de uma partição (D10). Devolve RouteChange."""
        changes = []
        for server in list(self.candidates):
            by_neighbor = self.candidates[server]
            stale = [n for n, c in by_neighbor.items() if now - c["last_seen"] > config.SERVER_EXPIRY]
            for neighbor_id in stale:
                del by_neighbor[neighbor_id]
            if stale:
                changes += self._recompute_or_forget(server)
        return changes

    def current_announces(self):
        """Anúncios atuais deste nó, um por servidor conhecido, para enviar a um vizinho que acabou de
        ficar "up" (D10): fica com rotas sem esperar pela ronda seguinte. Construídos a partir das
        rotas atuais (e não do último enviado, que pode já não corresponder a elas)."""
        announces = []
        if self.local is not None and self.node_id in self.last_sent:
            announces.append(self.last_sent[self.node_id])
        for server in sorted(self.rounds):
            announce = self._build_announce(server)
            if announce is not None:
                announces.append(announce)
        return announces

    # --- Interno ---

    def _recompute_or_forget(self, server):
        if not self.candidates[server]:
            return self._forget_server(server)
        return self._recompute(server)

    def _recompute(self, server):
        """Escolhe a Origem de cada fluxo do servidor: o candidato de menor custo, ignorando os que
        têm via == este nó. Em caso de empate, o vizinho com o menor ID (escolha determinística)."""
        by_neighbor = self.candidates.get(server, {})
        streams = set()
        for candidate in by_neighbor.values():
            streams.update(candidate["streams"])

        changes = []
        for stream in sorted(streams):
            options = [(c["streams"][stream]["cost"], neighbor_id)
                       for neighbor_id, c in by_neighbor.items()
                       if stream in c["streams"] and c["streams"][stream]["via"] != self.node_id]
            flow = flow_name(server, stream)
            if not options:
                changes += self._remove_route(flow)
                continue
            cost, upstream = min(options)
            hops = by_neighbor[upstream]["streams"][stream]["hops"]
            route = self.routes.get(flow)
            if route is None:
                self.routes[flow] = {"server": server, "stream": stream, "upstream": upstream,
                                     "cost": cost, "hops": hops, "destinations": {}, "state": "inactive"}
                changes.append(RouteChange(flow, None, upstream, cost))
                continue
            if route["upstream"] != upstream:
                changes.append(RouteChange(flow, route["upstream"], upstream, cost))
            route.update(upstream=upstream, cost=cost, hops=hops)

        # Fluxos que nenhum vizinho anuncia já (ex.: o servidor deixou de ter essa stream)
        for flow in [f for f, r in self.routes.items() if r["server"] == server and r["stream"] not in streams]:
            changes += self._remove_route(flow)
        return changes

    def _remove_route(self, flow):
        route = self.routes.pop(flow, None)
        if route is None:
            return []
        return [RouteChange(flow, route["upstream"], None, None)]

    def _forget_server(self, server):
        del self.candidates[server]
        self.rounds.pop(server, None)
        self.last_sent.pop(server, None)
        changes = []
        for flow in [f for f, r in self.routes.items() if r["server"] == server]:
            changes += self._remove_route(flow)
        return changes

    def _build_announce(self, server):
        """O anúncio que este nó faria para o servidor: a ronda mais recente e, por stream, o custo,
        os saltos e a Origem da SUA rota. None se não tiver nenhuma rota para esse servidor."""
        streams = {r["stream"]: {"cost": r["cost"], "hops": r["hops"],
                                 "active": r["state"] == "active", "via": r["upstream"]}
                   for r in self.routes.values() if r["server"] == server}
        if not streams:
            return None
        epoch, seq = self.rounds[server]
        return {"server": server, "epoch": epoch, "seq": seq, "streams": streams}

    def _announce_if_changed(self, server):
        """D3: devolve o anúncio deste nó se for diferente do último enviado (e regista-o), senão None."""
        announce = self._build_announce(server)
        if announce is None:
            self.last_sent.pop(server, None)
            return None
        if announce == self.last_sent.get(server):
            return None
        self.last_sent[server] = announce
        return announce


class RoutingService:
    """Liga a RoutingTable (NodeState.routing) à rede: tarefas periódicas, mensagens e eventos dos vizinhos.

    Regra de concorrência (como nos outros serviços): a tabela só se lê e altera com o lock global,
    e os envios fazem-se depois de o largar.
    """

    def __init__(self, state, neighbors, scheduler, logger):
        self.state = state
        self.neighbors = neighbors      # NeighborManager
        self.scheduler = scheduler
        self.logger = logger
        self.video_files = {}           # stream -> ficheiro de vídeo (só usado na Fase 5)
        neighbors.register_handler(control.ANNOUNCE, self._on_announce)

    def set_server(self, streams):
        """Torna este nó servidor. streams = {nome: ficheiro}. Chamar antes de start()."""
        epoch = int(time.time() * 1000)     # D6: instante de arranque em ms
        self.video_files = dict(streams)
        with self.state.lock:
            self.state.routing.set_local_server(epoch, streams)
        self.logger.info(f"servidor {self.state.node_id}: streams {', '.join(sorted(streams))} (epoch {epoch})")

    @property
    def is_server(self):
        with self.state.lock:
            return self.state.routing.local is not None

    def start(self):
        if self.is_server:
            self.scheduler.add_periodic("anuncio", config.ANNOUNCE_INTERVAL, self.send_local_announce)

    # --- Papel servidor ---

    def send_local_announce(self):
        """Ronda seguinte do servidor: um ANNOUNCE a cada vizinho "up".

        O seq sobe mesmo sem vizinhos: só tem de crescer, não tem de ser contíguo.
        """
        with self.state.lock:
            announce = self.state.routing.next_local_announce()
        up = self.state.up_neighbors()
        msg = control.make_msg(control.ANNOUNCE, self.state.node_id, **announce)
        for neighbor in up:
            self.neighbors.send_to(neighbor.id, msg)
        self.logger.debug(f"ANNOUNCE {announce['server']} seq {announce['seq']} enviado a {len(up)} vizinhos")

    # --- Receção e reenvio ---

    def _on_announce(self, neighbor_id, msg):
        """ANNOUNCE recebido do vizinho neighbor_id (corre na thread leitora desse vizinho)."""
        try:
            server, round_, streams = parse_announce(msg)
        except ProtocolError as e:
            # D9: a mensagem é ignorada, a ligação mantém-se
            self.logger.warning(f"ANNOUNCE inválido de {neighbor_id}: {e}")
            return
        now = time.monotonic()
        with self.state.lock:
            cost = self._link_cost(neighbor_id, now)
            result = self.state.routing.on_announce(neighbor_id, server, round_, streams, cost, now)
        # Fora do lock: log e envios
        self._log_changes(result.changes)
        if result.forward is not None:
            self._send_to_all(result.forward, exclude=neighbor_id)

    def _link_cost(self, neighbor_id, now):
        """Custo do link vizinho -> este nó (D7). Chamar com o lock. Sem métricas para esse link
        (ligação acabada de fazer), o custo conservador: um link desconhecido nunca é preferido."""
        metrics = self.state.link_metrics.get(neighbor_id)
        if metrics is None:
            return config.DEFAULT_LINK_COST
        return link_cost(metrics, now=now)

    def _send_to_all(self, announce, exclude=None):
        """Envia o anúncio deste nó a todos os vizinhos "up", exceto exclude (de quem veio a cópia)."""
        msg = control.make_msg(control.ANNOUNCE, self.state.node_id, **announce)
        for neighbor in self.state.up_neighbors():
            if neighbor.id != exclude:
                self.neighbors.send_to(neighbor.id, msg)

    def _log_changes(self, changes):
        for change in changes:
            if change.old_upstream is None:
                self.logger.info(f"rota nova {change.flow}: Origem {change.new_upstream} ({change.cost:.1f} ms)")
            elif change.new_upstream is None:
                self.logger.info(f"rota {change.flow} removida (Origem era {change.old_upstream})")
            else:
                self.logger.info(f"rota {change.flow}: Origem {change.old_upstream} -> {change.new_upstream} "
                                 f"({change.cost:.1f} ms)")
