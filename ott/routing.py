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

Árvore de distribuição (ativação por soft state, ver decisoesTP.txt e docs/arvores.md):
- As rotas começam inativas. Um ACTIVATE {flow} de um vizinho acrescenta-o aos Destinos do fluxo; se
  o fluxo estava inativo, fica ativo e o nó envia ele próprio um ACTIVATE à sua Origem. Um fluxo que
  já estava ativo não propaga nada: é assim que os ramos se juntam e se forma a árvore.
- Cada nó renova a sua Origem de REFRESH_INTERVAL em REFRESH_INTERVAL enquanto tiver Destinos, e um
  Destino sem renovação durante DEST_EXPIRY é removido. DEACTIVATE é só uma otimização.
- Um vizinho que está nos Destinos de um fluxo nunca é escolhido como Origem desse fluxo.
- Rota ativa: só troca de Origem fora da janela de estabilização e se a melhoria passar a histerese
  relativa E a absoluta; se a Origem atual deixar de ser válida (caiu, deixou de anunciar, passou a ter
  via == este nó), troca de imediato (failover). Ao trocar: ACTIVATE à nova, DEACTIVATE à antiga.
- Make-before-break (Fase 6): numa troca em que a Origem antiga continua válida (melhoria pela
  histerese), o DEACTIVATE à antiga só sai quando chega o 1.º pacote de dados pela nova (data_from),
  ou ao fim de MBB_TIMEOUT. Entretanto o plano de dados aceita pacotes das duas e descarta os repetidos.
  No failover (Origem antiga morta ou inválida) não há nada a manter: o DEACTIVATE sai logo.
- O "local" nos Destinos é o cliente deste nó (comando "ativar" agora, papel cliente na Fase 5).
- PING: segue os Destinos a partir do servidor, só é aceite se vier da Origem do fluxo (RPF).

A RoutingTable não envia nada: as mensagens que as regras pedem (ACTIVATE/DEACTIVATE) ficam numa
caixa de saída (take_actions), que o RoutingService esvazia e envia depois de largar o lock.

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
# changes (lista de RouteChange) e recheck (True se uma troca de Origem foi adiada pela janela de
# estabilização: quem chama tem de chamar reevaluate() depois de STABILIZATION_WINDOW)
AnnounceResult = namedtuple("AnnounceResult", ["accepted", "forward", "changes", "recheck"],
                            defaults=(False,))
# Mensagem de ativação a enviar: kind = control.ACTIVATE ou control.DEACTIVATE; reason (para o log)
Action = namedtuple("Action", ["kind", "neighbor", "flow", "reason"])

LOCAL = "local"             # Destino que representa o cliente deste próprio nó
RENEWAL = "renovação"       # motivo das renovações periódicas (só no log de debug)


def flow_name(server, stream):
    """Nome de um fluxo: o par (servidor, stream), ex.: "O1/filmeA"."""
    return f"{server}{FLOW_SEPARATOR}{stream}"


def improves_enough(current, new):
    """Histerese de uma rota ativa: só vale a pena trocar se o custo novo for pelo menos HYSTERESIS
    (20%) menor E pelo menos HYSTERESIS_ABS (2 ms) menor. O limiar absoluto evita trocas por ruído
    quando os custos são todos pequenos (CORE sem atraso: 20% de 3 ms são 0,6 ms)."""
    return current - new >= config.HYSTERESIS_ABS and new <= current * (1 - config.HYSTERESIS)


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
        # Ronda (epoch, seq) mais recente vista de cada servidor, e o instante em que começou
        # (primeira cópia recebida): a janela de estabilização conta a partir daí
        self.rounds = {}
        self.round_since = {}
        # candidates[servidor][vizinho] = {"round", "last_seen",
        #     "streams": {stream: {"cost", "hops", "active", "via"}}}
        # o que cada vizinho anunciou, com o custo do link e o salto já somados (D7)
        self.candidates = {}
        # routes[fluxo] = {"server", "stream", "upstream", "cost", "hops", "destinations", "state"}
        # destinations = {vizinho: instante de expiração, LOCAL: None}; state = "inactive" | "active".
        # Nas rotas das streams deste nó (servidor) upstream é None.
        self.routes = {}
        # Último anúncio enviado para cada servidor (D3: só se envia um anúncio diferente deste)
        self.last_sent = {}
        # Se este nó for servidor: {"epoch", "seq", "streams": [nomes]}
        self.local = None
        # Fluxos pedidos pelo cliente local: ficam pedidos mesmo enquanto não houver rota
        self.wanted = set()
        # Servidores com uma troca de Origem adiada pela janela de estabilização
        self.deferred = set()
        # Trocas make-before-break por terminar: {fluxo: (Origem antiga, prazo)}. A antiga continua a
        # mandar dados até chegar o 1.º pacote pela nova (data_from) ou até ao prazo (expire_switches)
        self.switching = {}
        # Caixa de saída: Action a enviar (take_actions)
        self.outbox = []

    def take_actions(self):
        """Devolve e esvazia a caixa de saída. Quem chama envia as mensagens depois de largar o lock."""
        actions, self.outbox = self.outbox, []
        return actions

    # --- Papel servidor ---

    def set_local_server(self, epoch, streams):
        """Torna este nó servidor das streams dadas. epoch = instante de arranque em ms (D6).
        Cada stream ganha uma rota sem Origem (upstream None), onde se penduram os Destinos."""
        self.local = {"epoch": epoch, "seq": 0, "streams": sorted(streams)}
        for stream in self.local["streams"]:
            self.routes[flow_name(self.node_id, stream)] = {
                "server": self.node_id, "stream": stream, "upstream": None, "cost": 0.0, "hops": 0,
                "destinations": {}, "state": "inactive"}

    def next_local_announce(self):
        """Ronda seguinte do servidor local: incrementa o seq e devolve o anúncio (custo 0, 0 saltos)."""
        self.local["seq"] += 1
        announce = {
            "server": self.node_id,
            "epoch": self.local["epoch"],
            "seq": self.local["seq"],
            "streams": {s: {"cost": 0.0, "hops": 0,
                            "active": self.routes[flow_name(self.node_id, s)]["state"] == "active",
                            "via": None}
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
            self.round_since[server] = now

        # D2: guarda sempre, mesmo que seja pior que o melhor candidato
        self.candidates.setdefault(server, {})[neighbor_id] = {
            "round": round_,
            "last_seen": now,
            "streams": {s: {"cost": info["cost"] + link_cost, "hops": info["hops"] + 1,
                            "active": info["active"], "via": info["via"]}
                        for s, info in streams.items()},
        }
        changes = self._recompute(server, now)
        return AnnounceResult(True, self._announce_if_changed(server), changes, server in self.deferred)

    def reevaluate(self, server, now):
        """Volta a escolher as Origens do servidor depois da janela de estabilização (ver recheck).
        Devolve AnnounceResult; forward, se existir, vai para todos os vizinhos."""
        if server not in self.candidates:
            return AnnounceResult(False, None, [])
        changes = self._recompute(server, now)
        return AnnounceResult(True, self._announce_if_changed(server), changes, server in self.deferred)

    # --- Vizinhos e expiração ---

    def on_neighbor_down(self, neighbor_id, now=None):
        """Retira o vizinho que caiu dos Destinos de todos os fluxos, apaga os seus candidatos e
        recalcula as Origens (failover imediato, sem esperar pela ronda seguinte). Não gera anúncios
        (D8/D10): a ronda seguinte corrige os custos em toda a rede. Devolve a lista de RouteChange.
        now só serve para o prazo de uma troca make-before-break (sem janela de estabilização)."""
        for flow, (old, _) in list(self.switching.items()):
            if old == neighbor_id:
                del self.switching[flow]        # a Origem antiga morreu: a troca acabou sozinha
        for flow, route in list(self.routes.items()):
            if route["destinations"].pop(neighbor_id, "ausente") != "ausente":
                self._deactivate_if_empty(flow, route)
        changes = []
        for server in list(self.candidates):
            if self.candidates[server].pop(neighbor_id, None) is not None:
                changes += self._recompute_or_forget(server, now, window=False)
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
                changes += self._recompute_or_forget(server, now)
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

    # --- Ativação (soft state) ---

    def on_activate(self, neighbor_id, flow, now):
        """ACTIVATE de um vizinho: acrescenta-o (ou renova-o) nos Destinos do fluxo.

        Devolve (aceite, detalhe): detalhe = "novo" ou RENEWAL se aceite, senão o motivo da recusa.
        Se o fluxo estava inativo, fica ativo e é pedido um ACTIVATE à Origem (caixa de saída).
        """
        route = self.routes.get(flow)
        if route is None:
            return False, "sem rota para o fluxo"
        if neighbor_id == route["upstream"]:
            # A Origem a pedir-nos o fluxo: os dois apontam um para o outro (rotas em transição).
            # Aceitar fechava um ciclo; a ronda seguinte desfaz a situação
            return False, "o pedinte é a Origem deste fluxo (ciclo)"
        if self.switching.get(flow, (None,))[0] == neighbor_id:
            # A Origem antiga passou a receber o fluxo por nós: já não manda dados, a troca acabou
            del self.switching[flow]
        detail = RENEWAL if neighbor_id in route["destinations"] else "novo"
        route["destinations"][neighbor_id] = now + config.DEST_EXPIRY
        self._activate(flow, route, "fluxo ativado")
        return True, detail

    def on_deactivate(self, neighbor_id, flow):
        """DEACTIVATE de um vizinho: retira-o dos Destinos. Devolve True se ele lá estava."""
        route = self.routes.get(flow)
        if route is None or neighbor_id not in route["destinations"]:
            return False
        del route["destinations"][neighbor_id]
        self._deactivate_if_empty(flow, route)
        return True

    def activate_local(self, flow):
        """O cliente local pede o fluxo. Fica pedido mesmo sem rota: é ativado quando a rota aparecer.
        Devolve True se a rota já existia (ativação imediata)."""
        self.wanted.add(flow)
        route = self.routes.get(flow)
        if route is None:
            return False
        route["destinations"][LOCAL] = None     # o cliente local não expira: sai com deactivate_local
        self._activate(flow, route, "pedido pelo cliente local")
        return True

    def deactivate_local(self, flow):
        """O cliente local deixa de querer o fluxo. Devolve True se o tinha pedido."""
        if flow not in self.wanted:
            return False
        self.wanted.discard(flow)
        route = self.routes.get(flow)
        if route is not None and route["destinations"].pop(LOCAL, "ausente") != "ausente":
            self._deactivate_if_empty(flow, route)
        return True

    def expire_destinations(self, now):
        """Remove os Destinos sem renovação há DEST_EXPIRY. Devolve [(fluxo, vizinho)] removidos."""
        expired = []
        for flow, route in list(self.routes.items()):
            stale = [d for d, deadline in route["destinations"].items()
                     if deadline is not None and deadline <= now]
            for destination in stale:
                del route["destinations"][destination]
                expired.append((flow, destination))
            if stale:
                self._deactivate_if_empty(flow, route)
        return expired

    def refresh(self):
        """Renovação periódica: um ACTIVATE à Origem de cada fluxo ativo (cada nó renova a sua Origem
        de forma independente, não propaga as renovações que recebe)."""
        for flow, route in sorted(self.routes.items()):
            if route["state"] == "active" and route["upstream"] is not None:
                self.outbox.append(Action(control.ACTIVATE, route["upstream"], flow, RENEWAL))

    def flows_by_upstream(self):
        """{vizinho: {fluxos}} dos fluxos ativos que este nó recebe agora de cada vizinho (a sua Origem).
        Usado na medição passiva da largura de banda (RoutingService.check_bandwidth)."""
        flows = {}
        for flow, route in self.routes.items():
            if route["state"] == "active" and route["upstream"] is not None:
                flows.setdefault(route["upstream"], set()).add(flow)
        return flows

    # --- Make-before-break (Fase 6) ---

    def data_from(self, flow, src):
        """Plano de dados: chegou um pacote do fluxo vindo do vizinho src. Devolve (aceite, em_troca).

        aceite: src é a Origem do fluxo, ou a Origem antiga de uma troca por terminar (RPF alargado).
        em_troca: o fluxo estava numa troca make-before-break; os pacotes podem vir repetidos pelos dois
        caminhos, e quem chama descarta os repetidos.
        O 1.º pacote vindo da Origem nova termina a troca: DEACTIVATE à antiga (caixa de saída).
        """
        route = self.routes.get(flow)
        if route is None:
            return False, False
        pending = self.switching.get(flow)
        if src == route["upstream"]:
            if pending is not None:
                del self.switching[flow]
                self.outbox.append(Action(control.DEACTIVATE, pending[0], flow,
                                          "make-before-break: chegaram dados pela Origem nova"))
            return True, pending is not None
        return pending is not None and src == pending[0], pending is not None

    def expire_switches(self, now):
        """Trocas sem dados pela Origem nova ao fim de MBB_TIMEOUT: larga a antiga na mesma (a nova
        pode ainda não ter o fluxo, mas manter as duas para sempre gastava largura de banda).
        Devolve [(fluxo, Origem antiga)]."""
        expired = []
        for flow, (old, deadline) in list(self.switching.items()):
            if deadline <= now:
                del self.switching[flow]
                self.outbox.append(Action(control.DEACTIVATE, old, flow,
                                          f"make-before-break: sem dados pela Origem nova em {config.MBB_TIMEOUT:.0f} s"))
                expired.append((flow, old))
        return expired

    def ping_targets(self, flow, from_neighbor):
        """Para onde reenviar um PING do fluxo que chegou de from_neighbor (None = gerado aqui pelo
        servidor). Devolve (Destinos, None) ou (None, motivo) se for descartado.

        RPF: um PING só é aceite se vier da Origem do fluxo. Um PING que chegue por outro vizinho
        seguiu um ramo que não é o deste nó (rotas em transição) e reenviá-lo podia duplicá-lo."""
        route = self.routes.get(flow)
        if route is None:
            return None, "sem rota para o fluxo"
        if from_neighbor != route["upstream"]:
            return None, f"RPF: veio de {from_neighbor}, a Origem é {route['upstream']}"
        return sorted(route["destinations"]), None

    # --- Interno ---

    def _activate(self, flow, route, reason):
        if route["state"] != "active":
            route["state"] = "active"
            if route["upstream"] is not None:
                self.outbox.append(Action(control.ACTIVATE, route["upstream"], flow, reason))

    def _deactivate_if_empty(self, flow, route):
        if not route["destinations"] and route["state"] == "active":
            route["state"] = "inactive"
            self._drop_switch(flow, "sem Destinos")
            if route["upstream"] is not None:
                self.outbox.append(Action(control.DEACTIVATE, route["upstream"], flow, "sem Destinos"))

    def _drop_switch(self, flow, reason, keep=None):
        """Cancela a troca por terminar do fluxo: DEACTIVATE à Origem antiga (exceto se for keep)."""
        pending = self.switching.pop(flow, None)
        if pending is not None and pending[0] != keep:
            self.outbox.append(Action(control.DEACTIVATE, pending[0], flow, reason))

    def _switch(self, flow, old, new, keep_old, now):
        """Rota ativa troca de Origem: ACTIVATE à nova e, se keep_old, make-before-break (a antiga só é
        largada quando chegarem dados pela nova); senão, DEACTIVATE já à antiga."""
        self.outbox.append(Action(control.ACTIVATE, new, flow, "mudança de Origem"))
        # Uma troca anterior ainda por terminar: essa Origem já não é a atual nem a nova, larga-se já
        self._drop_switch(flow, "mudança de Origem (troca anterior por terminar)", keep=new)
        if keep_old:
            self.switching[flow] = (old, now + config.MBB_TIMEOUT)
        else:
            self.outbox.append(Action(control.DEACTIVATE, old, flow, "mudança de Origem"))

    def _recompute_or_forget(self, server, now=None, window=True):
        if not self.candidates[server]:
            return self._forget_server(server)
        return self._recompute(server, now, window)

    def _recompute(self, server, now=None, window=True):
        """Escolhe a Origem de cada fluxo do servidor entre os candidatos válidos: os que não têm
        via == este nó e não estão nos Destinos do fluxo. Em caso de empate, o vizinho com o menor ID.

        Rota inativa: segue sempre o melhor candidato. Rota ativa cuja Origem continua válida: só
        troca fora da janela de estabilização e se a melhoria passar a histerese (improves_enough).
        window=False (vizinho que caiu): sem janela, só histerese.
        Troca com a Origem antiga ainda válida: make-before-break (precisa de now para o prazo).
        """
        self.deferred.discard(server)
        by_neighbor = self.candidates.get(server, {})
        streams = set()
        for candidate in by_neighbor.values():
            streams.update(candidate["streams"])

        changes = []
        for stream in sorted(streams):
            flow = flow_name(server, stream)
            route = self.routes.get(flow)
            destinations = route["destinations"] if route is not None else {}
            options = {neighbor_id: c["streams"][stream] for neighbor_id, c in by_neighbor.items()
                       if stream in c["streams"] and c["streams"][stream]["via"] != self.node_id
                       and neighbor_id not in destinations}
            if not options:
                changes += self._remove_route(flow)
                continue
            best = min(options, key=lambda n: (options[n]["cost"], n))
            if route is None:
                changes.append(self._new_route(flow, server, stream, best, options[best]))
                continue
            upstream = route["upstream"]
            if (best != upstream and route["state"] == "active" and upstream in options
                    and self._keep_upstream(server, options[upstream]["cost"], options[best]["cost"],
                                            now if window else None)):
                best = upstream
            if best != upstream:
                changes.append(RouteChange(flow, upstream, best, options[best]["cost"]))
                if route["state"] == "active":
                    # Primeiro pede o fluxo à nova Origem; a antiga é largada já (failover: morreu ou
                    # deixou de ser válida) ou quando chegarem dados pela nova (make-before-break)
                    self._switch(flow, upstream, best, upstream in options and now is not None, now)
            route.update(upstream=best, cost=options[best]["cost"], hops=options[best]["hops"])

        # Fluxos que nenhum vizinho anuncia já (ex.: o servidor deixou de ter essa stream)
        for flow in [f for f, r in self.routes.items() if r["server"] == server and r["stream"] not in streams]:
            changes += self._remove_route(flow)
        return changes

    def _keep_upstream(self, server, current_cost, best_cost, now):
        """True se uma rota ativa deve manter a Origem atual (ainda válida) em vez do melhor candidato."""
        if now is not None and now - self.round_since.get(server, now) < config.STABILIZATION_WINDOW:
            # Ronda acabada de começar: a melhor cópia pode ainda não ter chegado. Decide-se depois
            self.deferred.add(server)
            return True
        return not improves_enough(current_cost, best_cost)

    def _new_route(self, flow, server, stream, upstream, info):
        route = {"server": server, "stream": stream, "upstream": upstream, "cost": info["cost"],
                 "hops": info["hops"], "destinations": {}, "state": "inactive"}
        self.routes[flow] = route
        if flow in self.wanted:
            route["destinations"][LOCAL] = None
            self._activate(flow, route, "pedido pelo cliente local")
        return RouteChange(flow, None, upstream, info["cost"])

    def _remove_route(self, flow):
        route = self.routes.pop(flow, None)
        if route is None:
            return []
        if route["state"] == "active":
            # Os Destinos perdem-se; eles continuam a renovar e voltam a entrar quando a rota voltar
            self._drop_switch(flow, "rota removida")
            self.outbox.append(Action(control.DEACTIVATE, route["upstream"], flow, "rota removida"))
        return [RouteChange(flow, route["upstream"], None, None)]

    def _forget_server(self, server):
        del self.candidates[server]
        self.rounds.pop(server, None)
        self.round_since.pop(server, None)
        self.last_sent.pop(server, None)
        self.deferred.discard(server)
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


def routes_text(state):
    """Texto com as rotas e os candidatos, para o comando "rotas" e para os logs."""
    now = time.monotonic()
    with state.lock:
        table = state.routing
        lines = [f"Rotas de {state.node_id}: {len(table.routes)} fluxos"
                 + (f", pedidos pelo cliente local: {', '.join(sorted(table.wanted))}" if table.wanted else "")]
        for flow, r in sorted(table.routes.items()):
            origin = "(servidor local)" if r["upstream"] is None else f"Origem {r['upstream']}"
            destinations = ", ".join(
                d if deadline is None else f"{d} ({deadline - now:.0f}s)"
                for d, deadline in sorted(r["destinations"].items())) or "-"
            state_text = "ativa" if r["state"] == "active" else "inativa"
            if flow in table.switching:
                state_text += f", a largar {table.switching[flow][0]} (make-before-break)"
            lines.append(f"  {flow} custo {r['cost']:.1f} ms {r['hops']} saltos {origin} "
                         f"Destinos [{destinations}] {state_text}")
        for server, by_neighbor in sorted(table.candidates.items()):
            epoch, seq = table.rounds[server]
            lines.append(f"  candidatos para {server} (ronda {epoch}/{seq}):")
            for neighbor_id, c in sorted(by_neighbor.items()):
                streams = "; ".join(
                    f"{s} {i['cost']:.1f} ms via {i['via']}{' ativo' if i['active'] else ''}"
                    for s, i in sorted(c["streams"].items()))
                lines.append(f"    {neighbor_id}: {streams} (há {now - c['last_seen']:.1f}s)")
    return "\n".join(lines)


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
        self._rechecks = set()          # servidores com reavaliação já marcada (com o lock global)
        self._ping_id = 0
        neighbors.register_handler(control.ANNOUNCE, self._on_announce)
        neighbors.register_handler(control.ACTIVATE, self._on_activate)
        neighbors.register_handler(control.DEACTIVATE, self._on_deactivate)
        neighbors.register_handler(control.PING, self._on_ping)
        neighbors.add_up_listener(self._on_neighbor_up)
        neighbors.add_down_listener(self._on_neighbor_down)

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
        self.scheduler.add_periodic("expirar rotas", config.EXPIRY_CHECK_INTERVAL, self.expire)
        self.scheduler.add_periodic("renovar ativações", config.REFRESH_INTERVAL, self.refresh)
        self.scheduler.add_periodic("largura de banda", config.BW_CHECK_INTERVAL, self.check_bandwidth)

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

    def start_ping(self, flow):
        """Comando "ping": o servidor do fluxo envia um PING pela árvore ativa. Devolve texto para o terminal."""
        with self.state.lock:
            targets, reason = self.state.routing.ping_targets(flow, None)
            self._ping_id += 1
            ping_id = self._ping_id
        if targets is None:
            return f"não é possível enviar PING de {flow}: {reason} (só o servidor do fluxo gera PING)"
        msg = control.make_msg(control.PING, self.state.node_id, server=self.state.node_id, flow=flow,
                               ping_id=ping_id, ttl=config.TTL, path=[self.state.node_id])
        sent = self._send_ping(msg, targets)
        self.logger.info(f"PING {flow} #{ping_id} enviado a {', '.join(sent) or '(ninguém: fluxo sem Destinos)'}")
        return f"PING #{ping_id} enviado a {', '.join(sent) or 'ninguém (fluxo inativo)'}"

    # --- Cliente local (comandos "ativar"/"desativar"; papel cliente na Fase 5) ---

    def activate_local(self, flow):
        with self.state.lock:
            immediate = self.state.routing.activate_local(flow)
            actions = self.state.routing.take_actions()
        self._send_actions(actions)
        if immediate:
            return f"{flow} pedido"
        return f"{flow} pedido; ainda sem rota, é ativado quando chegar um ANNOUNCE com ele"

    def deactivate_local(self, flow):
        with self.state.lock:
            known = self.state.routing.deactivate_local(flow)
            actions = self.state.routing.take_actions()
        self._send_actions(actions)
        return f"{flow} largado" if known else f"{flow} não estava pedido"

    # --- Tarefas periódicas ---

    def expire(self):
        """Candidatos e Destinos expirados (soft state)."""
        now = time.monotonic()
        with self.state.lock:
            changes = self.state.routing.expire(now)
            expired = self.state.routing.expire_destinations(now)
            self.state.routing.expire_switches(now)
            actions = self.state.routing.take_actions()
        for flow, destination in expired:
            self.logger.info(f"{flow}: Destino {destination} expirou (sem renovação há {config.DEST_EXPIRY:.0f} s)")
        self._log_changes(changes)
        self._send_actions(actions)

    def check_bandwidth(self, now=None):
        """Medição passiva da largura de banda (Fase 6): em cada link, compara os quadros recebidos dos
        fluxos ativos que chegam por ele com os esperados (LinkMetrics.update_passive). Um link saturado
        passa a custar mais no próximo anúncio que chegar por ele, e a rota foge pela histerese.
        Só mexe nas métricas, por isso não envia nada."""
        now = time.monotonic() if now is None else now
        events = []
        with self.state.lock:
            by_upstream = self.state.routing.flows_by_upstream()
            for neighbor_id, metrics in sorted(self.state.link_metrics.items()):
                flows = by_upstream.get(neighbor_id, set())
                event = metrics.update_passive(flows, now)
                if event is not None:
                    events.append((neighbor_id, event, metrics.delivered_fraction(flows, now),
                                   metrics.available, link_cost(metrics, now=now)))
        for neighbor_id, event, fraction, available, cost in events:
            if event == "saturated":
                self.logger.info(f"link {neighbor_id} saturado: chegaram {fraction * 100:.0f}% dos quadros "
                                 f"esperados; disponível {available / 1e6:.2f} Mbit/s, custo {cost:.1f} ms")
            elif event == "recovered":
                self.logger.info(f"link {neighbor_id} recuperou: chegam os quadros todos; custo {cost:.1f} ms")
            else:
                self.logger.info(f"link {neighbor_id}: a medição de saturação expirou "
                                 f"({config.BW_HOLD:.0f} s); custo {cost:.1f} ms")

    def refresh(self):
        with self.state.lock:
            self.state.routing.refresh()
            actions = self.state.routing.take_actions()
        self._send_actions(actions)

    # --- Eventos dos vizinhos ---

    def _on_neighbor_up(self, neighbor_id):
        """D10: um vizinho novo recebe já os anúncios atuais, sem esperar pela ronda seguinte."""
        with self.state.lock:
            announces = self.state.routing.current_announces()
        for announce in announces:
            self.neighbors.send_to(neighbor_id, control.make_msg(control.ANNOUNCE, self.state.node_id, **announce))
        if announces:
            self.logger.debug(f"{len(announces)} ANNOUNCE atuais enviados ao vizinho novo {neighbor_id}")

    def _on_neighbor_down(self, neighbor_id, reason):
        with self.state.lock:
            changes = self.state.routing.on_neighbor_down(neighbor_id, time.monotonic())
            actions = self.state.routing.take_actions()
        self._log_changes(changes)
        self._send_actions(actions)

    def send_pending_actions(self):
        """Envia o que estiver na caixa de saída (ex.: o DEACTIVATE do fim de uma troca make-before-break,
        pedido pelo plano de dados)."""
        with self.state.lock:
            actions = self.state.routing.take_actions()
        self._send_actions(actions)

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
            actions = self.state.routing.take_actions()
            self._schedule_recheck(server, result.recheck)
        # Fora do lock: log e envios
        self._log_changes(result.changes)
        self._send_actions(actions)
        if result.forward is not None:
            self._send_to_all(result.forward, exclude=neighbor_id)

    def _schedule_recheck(self, server, needed):
        """Marca uma reavaliação das rotas do servidor no fim da janela de estabilização. Chamar com o lock."""
        if needed and server not in self._rechecks:
            self._rechecks.add(server)
            self.scheduler.call_later(f"reavaliar {server}", config.STABILIZATION_WINDOW,
                                      lambda: self._reevaluate(server))

    def _reevaluate(self, server):
        now = time.monotonic()
        with self.state.lock:
            self._rechecks.discard(server)
            result = self.state.routing.reevaluate(server, now)
            actions = self.state.routing.take_actions()
            self._schedule_recheck(server, result.recheck)
        self._log_changes(result.changes)
        self._send_actions(actions)
        if result.forward is not None:
            self._send_to_all(result.forward)

    def _on_activate(self, neighbor_id, msg):
        flow = msg.get("flow")
        if not isinstance(flow, str) or not flow:
            self.logger.warning(f"ACTIVATE inválido de {neighbor_id}: sem fluxo")
            return
        with self.state.lock:
            accepted, detail = self.state.routing.on_activate(neighbor_id, flow, time.monotonic())
            actions = self.state.routing.take_actions()
        if not accepted:
            self.logger.info(f"ACTIVATE {flow} de {neighbor_id} recusado: {detail}")
        elif detail == RENEWAL:
            self.logger.debug(f"ACTIVATE {flow} de {neighbor_id} (renovação)")
        else:
            self.logger.info(f"{flow}: Destino novo {neighbor_id}")
        self._send_actions(actions)

    def _on_deactivate(self, neighbor_id, msg):
        flow = msg.get("flow")
        if not isinstance(flow, str) or not flow:
            self.logger.warning(f"DEACTIVATE inválido de {neighbor_id}: sem fluxo")
            return
        with self.state.lock:
            removed = self.state.routing.on_deactivate(neighbor_id, flow)
            actions = self.state.routing.take_actions()
        if removed:
            self.logger.info(f"{flow}: Destino {neighbor_id} saiu (DEACTIVATE)")
        self._send_actions(actions)

    def _on_ping(self, neighbor_id, msg):
        """PING do servidor: regista no log e reenvia aos Destinos, se vier da Origem (RPF)."""
        flow, ping_id, ttl, path = msg.get("flow"), msg.get("ping_id"), msg.get("ttl"), msg.get("path")
        if (not isinstance(flow, str) or not _is_count(ping_id) or not _is_count(ttl)
                or not isinstance(path, list) or not all(isinstance(p, str) for p in path)):
            self.logger.warning(f"PING inválido de {neighbor_id}")
            return
        path = path + [self.state.node_id]
        route_text = " > ".join(path)
        with self.state.lock:
            targets, reason = self.state.routing.ping_targets(flow, neighbor_id)
        if targets is None:
            self.logger.info(f"PING {flow} #{ping_id} de {neighbor_id} descartado: {reason}")
            return
        if LOCAL in targets:
            self.logger.info(f"PING {flow} #{ping_id} chegou ao cliente local: caminho {route_text}")
        if ttl <= 1:
            self.logger.info(f"PING {flow} #{ping_id} descartado: TTL esgotado (caminho {route_text})")
            return
        forward = control.make_msg(control.PING, self.state.node_id, server=msg.get("server"), flow=flow,
                                   ping_id=ping_id, ttl=ttl - 1, path=path)
        sent = self._send_ping(forward, targets)
        self.logger.info(f"PING {flow} #{ping_id} de {neighbor_id} (caminho {route_text}) "
                         f"reenviado a {', '.join(sent) or '-'}")

    def _send_ping(self, msg, targets):
        sent = []
        for target in targets:
            if target != LOCAL and self.neighbors.send_to(target, msg):
                sent.append(target)
        return sent

    # --- Auxiliares ---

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

    def _send_actions(self, actions):
        """Envia os ACTIVATE/DEACTIVATE pedidos pela tabela (fora do lock)."""
        for action in actions:
            if action.kind == control.ACTIVATE and action.reason != RENEWAL:
                # O fluxo começa (ou volta) a vir deste vizinho: a medição passiva recomeça do zero
                with self.state.lock:
                    metrics = self.state.link_metrics.get(action.neighbor)
                    if metrics is not None:
                        metrics.reset_flow(action.flow)
            sent = self.neighbors.send_to(action.neighbor, control.make_msg(action.kind, self.state.node_id,
                                                                            flow=action.flow))
            text = f"{action.kind} {action.flow} -> {action.neighbor} ({action.reason})"
            if not sent:
                self.logger.debug(f"{text} não enviado: vizinho não está up")
            elif action.reason == RENEWAL:
                self.logger.debug(text)
            else:
                self.logger.info(text)

    def _log_changes(self, changes):
        for change in changes:
            if change.old_upstream is None:
                self.logger.info(f"rota nova {change.flow}: Origem {change.new_upstream} ({change.cost:.1f} ms)")
            elif change.new_upstream is None:
                self.logger.info(f"rota {change.flow} removida (Origem era {change.old_upstream})")
            else:
                self.logger.info(f"rota {change.flow}: Origem {change.old_upstream} -> {change.new_upstream} "
                                 f"({change.cost:.1f} ms)")
