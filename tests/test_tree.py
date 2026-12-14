"""Testes da árvore de distribuição: ativação por soft state, Destinos, histerese, failover e PING.

A maior parte corre sobre RoutingTable (sem rede): o TreeNetwork entrega os ANNOUNCE e as mensagens
da caixa de saída (ACTIVATE/DEACTIVATE) entre as tabelas dos nós.
"""

import collections
import logging
import unittest

from ott import config
from ott.metrics import LinkMetrics
from ott.protocol import control
from ott.routing import (LOCAL, RENEWAL, Action, RoutingService, RoutingTable, improves_enough)
from ott.scheduler import Scheduler
from ott.state import Neighbor, NodeState
from tests.test_metrics import _TestNode, free_control_port as free_port, free_udp_port
from tests.test_neighbors import wait_until
from tests.test_repair import _Lines

EPOCH = 1_000_000
T0 = 100.0
FLOW = "O1/filmeA"
LATER = T0 + config.STABILIZATION_WINDOW + 0.01   # já fora da janela de estabilização

# Cenário 2 do enunciado (o mesmo de test_routing), custo de cada link igual nos dois sentidos
SCENARIO2 = {("O1", "O2"): 2.0, ("O2", "O3"): 3.0, ("O2", "O4"): 2.0,
             ("O3", "O4"): 2.0, ("O3", "O5"): 2.0, ("O4", "O6"): 2.0}


def streams(cost, hops=1, via="O1", active=False, names=("filmeA",)):
    return {s: {"cost": cost, "hops": hops, "active": active, "via": via} for s in names}


class TreeNetwork:
    """Vários nós com uma RoutingTable cada; entrega em FIFO os ANNOUNCE e as ações de ativação."""

    def __init__(self, links, server="O1", names=("filmeA",)):
        self.links = dict(links)
        self.tables = {}
        for a, b in links:
            self.tables.setdefault(a, RoutingTable(a))
            self.tables.setdefault(b, RoutingTable(b))
        self.tables[server].set_local_server(EPOCH, names)
        self.server = server
        self.sent = collections.Counter()      # (tipo, origem, destino) -> nº de mensagens

    def neighbors(self, node):
        return sorted({b for a, b in self.links if a == node} | {a for a, b in self.links if b == node})

    def cost(self, a, b):
        return self.links.get((a, b), self.links.get((b, a)))

    def flood(self, now=T0):
        queue = collections.deque()
        announce = self.tables[self.server].next_local_announce()
        for n in self.neighbors(self.server):
            queue.append((self.server, n, announce))
        while queue:
            src, dst, announce = queue.popleft()
            result = self.tables[dst].on_announce(src, announce["server"], (announce["epoch"], announce["seq"]),
                                                  announce["streams"], self.cost(src, dst), now)
            if result.forward is not None:
                queue.extend((dst, n, result.forward) for n in self.neighbors(dst) if n != src)
        self.deliver(now)

    def deliver(self, now=T0):
        """Entrega as ações de todas as caixas de saída até não haver mais nenhuma."""
        while True:
            pending = [(node, a) for node, t in sorted(self.tables.items()) for a in t.take_actions()]
            if not pending:
                return
            for node, action in pending:
                self.sent[(action.kind, node, action.neighbor)] += 1
                target = self.tables[action.neighbor]
                if action.kind == control.ACTIVATE:
                    target.on_activate(node, action.flow, now)
                else:
                    target.on_deactivate(node, action.flow)

    def tree(self, flow=FLOW):
        """Arestas ativas da árvore: {(pai, filho)} segundo os Destinos de cada nó (sem o "local")."""
        return {(node, d) for node, t in self.tables.items() if flow in t.routes
                for d in t.routes[flow]["destinations"] if d != LOCAL}

    def active(self, flow=FLOW):
        return {n for n, t in self.tables.items() if flow in t.routes and t.routes[flow]["state"] == "active"}


class TreeFormationTest(unittest.TestCase):
    """Rotas do cenário 2: O2<-O1, O3<-O2, O4<-O2, O5<-O3, O6<-O4."""

    def setUp(self):
        self.net = TreeNetwork(SCENARIO2)
        self.net.flood()

    def test_routes_start_inactive(self):
        self.assertEqual(self.net.active(), set())
        self.assertEqual(self.net.tree(), set())

    def test_one_client_activates_the_path_to_the_server(self):
        self.net.tables["O5"].activate_local(FLOW)
        self.net.deliver()
        self.assertEqual(self.net.tree(), {("O1", "O2"), ("O2", "O3"), ("O3", "O5")})
        self.assertEqual(self.net.active(), {"O1", "O2", "O3", "O5"})

    def test_second_client_joins_the_existing_branch(self):
        self.net.tables["O5"].activate_local(FLOW)
        self.net.deliver()
        self.net.tables["O6"].activate_local(FLOW)
        self.net.deliver()
        self.assertEqual(self.net.tree(), {("O1", "O2"), ("O2", "O3"), ("O3", "O5"), ("O2", "O4"), ("O4", "O6")})
        # O O2 já recebia o fluxo: o pedido do O4 parou nele, o O1 só recebeu um ACTIVATE
        self.assertEqual(self.net.sent[(control.ACTIVATE, "O2", "O1")], 1)

    def test_tree_has_no_cycles_and_each_node_one_parent(self):
        for client in ("O5", "O6", "O3"):
            self.net.tables[client].activate_local(FLOW)
            self.net.deliver()
        parents = collections.Counter(child for _, child in self.net.tree())
        self.assertTrue(all(count == 1 for count in parents.values()), parents)
        # O pai de cada nó na árvore é a sua Origem
        for parent, child in self.net.tree():
            self.assertEqual(self.net.tables[child].routes[FLOW]["upstream"], parent)

    def test_announce_reports_active_flows(self):
        self.net.tables["O5"].activate_local(FLOW)
        self.net.deliver()
        self.assertTrue(self.net.tables["O1"].next_local_announce()["streams"]["filmeA"]["active"])
        [announce] = self.net.tables["O3"].current_announces()
        self.assertTrue(announce["streams"]["filmeA"]["active"])

    def test_client_leaves_branch_is_pruned_up_to_the_junction(self):
        self.net.tables["O5"].activate_local(FLOW)
        self.net.tables["O6"].activate_local(FLOW)
        self.net.deliver()
        self.net.tables["O6"].deactivate_local(FLOW)
        self.net.deliver()
        self.assertEqual(self.net.tree(), {("O1", "O2"), ("O2", "O3"), ("O3", "O5")})
        self.assertNotIn("O4", self.net.active())
        self.assertEqual(self.net.sent[(control.DEACTIVATE, "O2", "O1")], 0)    # O2 continua a servir o O3

    def test_last_client_leaves_whole_tree_is_inactive(self):
        self.net.tables["O5"].activate_local(FLOW)
        self.net.deliver()
        self.net.tables["O5"].deactivate_local(FLOW)
        self.net.deliver()
        self.assertEqual((self.net.tree(), self.net.active()), (set(), set()))


class SoftStateTest(unittest.TestCase):
    def setUp(self):
        self.net = TreeNetwork(SCENARIO2)
        self.net.flood()
        self.net.tables["O5"].activate_local(FLOW)
        self.net.deliver()

    def test_refresh_renews_only_the_own_upstream(self):
        o3 = self.net.tables["O3"]
        o3.refresh()
        actions = o3.take_actions()
        self.assertEqual([(a.kind, a.neighbor, a.reason) for a in actions], [(control.ACTIVATE, "O2", RENEWAL)])
        o4 = self.net.tables["O4"]     # rota inativa: não renova nada
        o4.refresh()
        self.assertEqual(o4.take_actions(), [])

    def test_destination_without_renewal_expires(self):
        o3 = self.net.tables["O3"]
        self.assertEqual(o3.expire_destinations(T0 + config.DEST_EXPIRY - 0.1), [])
        expired = o3.expire_destinations(T0 + config.DEST_EXPIRY)
        self.assertEqual(expired, [(FLOW, "O5")])
        self.assertEqual(o3.routes[FLOW]["state"], "inactive")
        self.assertEqual([(a.kind, a.neighbor) for a in o3.take_actions()], [(control.DEACTIVATE, "O2")])

    def test_renewal_postpones_expiry(self):
        o3 = self.net.tables["O3"]
        o3.on_activate("O5", FLOW, T0 + 4)
        self.assertEqual(o3.expire_destinations(T0 + config.DEST_EXPIRY + 1), [])
        self.assertEqual(o3.routes[FLOW]["destinations"]["O5"], T0 + 4 + config.DEST_EXPIRY)

    def test_local_client_never_expires(self):
        o5 = self.net.tables["O5"]
        self.assertEqual(o5.expire_destinations(T0 + 1000), [])
        self.assertEqual(o5.routes[FLOW]["destinations"], {LOCAL: None})

    def test_neighbor_down_leaves_the_destinations(self):
        o3 = self.net.tables["O3"]
        o3.on_neighbor_down("O5")
        self.assertEqual((o3.routes[FLOW]["destinations"], o3.routes[FLOW]["state"]), ({}, "inactive"))
        self.assertIn((control.DEACTIVATE, "O2"), [(a.kind, a.neighbor) for a in o3.take_actions()])


class ActivateRulesTest(unittest.TestCase):
    def setUp(self):
        self.t = RoutingTable("O3")
        self.t.on_announce("O2", "O1", (EPOCH, 1), streams(2.0), 3.0, T0)

    def test_activate_without_route_is_refused(self):
        self.assertEqual(self.t.on_activate("O5", "O9/filmeX", T0), (False, "sem rota para o fluxo"))

    def test_activate_from_the_upstream_is_refused(self):
        accepted, reason = self.t.on_activate("O2", FLOW, T0)
        self.assertFalse(accepted)
        self.assertIn("ciclo", reason)
        self.assertEqual(self.t.routes[FLOW]["destinations"], {})

    def test_first_activate_goes_upstream_renewal_does_not(self):
        self.assertEqual(self.t.on_activate("O5", FLOW, T0), (True, "novo"))
        self.assertEqual([(a.kind, a.neighbor) for a in self.t.take_actions()], [(control.ACTIVATE, "O2")])
        self.assertEqual(self.t.on_activate("O5", FLOW, T0 + 2), (True, RENEWAL))
        self.assertEqual(self.t.take_actions(), [])

    def test_deactivate_from_unknown_destination_changes_nothing(self):
        self.t.on_activate("O5", FLOW, T0)
        self.t.take_actions()
        self.assertFalse(self.t.on_deactivate("O4", FLOW))
        self.assertEqual(self.t.routes[FLOW]["state"], "active")

    def test_server_receives_activate_without_going_further(self):
        t = RoutingTable("O1")
        t.set_local_server(EPOCH, ["filmeA"])
        self.assertEqual(t.on_activate("O2", FLOW, T0), (True, "novo"))
        self.assertEqual(t.routes[FLOW]["state"], "active")
        self.assertEqual(t.take_actions(), [])

    def test_destination_is_never_chosen_as_upstream(self):
        self.t.on_activate("O5", FLOW, T0)
        # O O5 anuncia um caminho muito melhor (via O4, não via O3): mesmo assim não pode ser Origem
        self.t.on_announce("O5", "O1", (EPOCH, 2), streams(0.5, via="O4"), 0.5, LATER)
        self.t.reevaluate("O1", LATER + config.STABILIZATION_WINDOW)     # já sem janela de estabilização
        self.assertEqual(self.t.routes[FLOW]["upstream"], "O2")

    def test_local_request_before_route_is_activated_when_route_appears(self):
        t = RoutingTable("O5")
        self.assertFalse(t.activate_local(FLOW))
        t.on_announce("O3", "O1", (EPOCH, 1), streams(5.0, 2, "O2"), 2.0, T0)
        self.assertEqual(t.routes[FLOW]["state"], "active")
        self.assertEqual([(a.kind, a.neighbor) for a in t.take_actions()], [(control.ACTIVATE, "O3")])

    def test_local_request_survives_route_loss(self):
        t = RoutingTable("O5")
        t.activate_local(FLOW)
        t.on_announce("O3", "O1", (EPOCH, 1), streams(5.0, 2, "O2"), 2.0, T0)
        t.on_neighbor_down("O3")                                # perde a rota
        self.assertNotIn(FLOW, t.routes)
        t.on_announce("O4", "O1", (EPOCH, 2), streams(4.0, 2, "O2"), 2.0, T0 + 2)
        self.assertEqual(t.routes[FLOW]["state"], "active")    # volta ativa pela nova Origem
        self.assertIn((control.ACTIVATE, "O4"), [(a.kind, a.neighbor) for a in t.take_actions()])


class HysteresisTest(unittest.TestCase):
    """O3 com a rota ativa pelo O2 (custo 10) e uma alternativa pelo O4."""

    def setUp(self):
        self.t = RoutingTable("O3")
        self.t.on_announce("O2", "O1", (EPOCH, 1), streams(7.0), 3.0, T0)       # 10 ms
        self.t.on_activate("O5", FLOW, T0)
        self.t.take_actions()

    def offer(self, cost, now=LATER, seq=2, neighbor="O4"):
        return self.t.on_announce(neighbor, "O1", (EPOCH, seq), streams(cost - 2.0, 2, "O2"), 2.0, now)

    def offer_after_window(self, cost):
        """Ronda 2 começa (cópia da Origem atual) e a alternativa chega já fora da janela."""
        self.t.on_announce("O2", "O1", (EPOCH, 2), streams(7.0), 3.0, T0 + 5)
        result = self.offer(cost, now=T0 + 5 + config.STABILIZATION_WINDOW)
        self.assertFalse(result.recheck)
        return result

    def test_improves_enough(self):
        self.assertTrue(improves_enough(10.0, 7.9))
        self.assertFalse(improves_enough(10.0, 8.5))       # 15% melhor: abaixo da histerese relativa
        self.assertFalse(improves_enough(3.0, 1.5))        # 50% melhor, mas só 1,5 ms: ruído
        self.assertTrue(improves_enough(30.0, 22.0))

    def test_small_improvement_keeps_active_upstream(self):
        self.offer_after_window(8.5)        # 15% e 1,5 ms melhor: não chega
        self.assertEqual(self.t.routes[FLOW]["upstream"], "O2")
        self.assertEqual(self.t.take_actions(), [])

    def test_large_improvement_switches_with_activate_before_deactivate(self):
        """Make-before-break: o ACTIVATE à nova sai logo; o DEACTIVATE à antiga só com dados pela nova."""
        self.offer_after_window(6.0)
        self.assertEqual(self.t.routes[FLOW]["upstream"], "O4")
        self.assertEqual([(a.kind, a.neighbor) for a in self.t.take_actions()], [(control.ACTIVATE, "O4")])
        self.assertEqual(self.t.data_from(FLOW, "O4"), (True, True))
        self.assertEqual([(a.kind, a.neighbor) for a in self.t.take_actions()], [(control.DEACTIVATE, "O2")])

    def test_kept_route_announces_the_cost_it_really_uses(self):
        self.offer_after_window(8.5)
        [announce] = self.t.current_announces()
        self.assertEqual((announce["streams"]["filmeA"]["cost"], announce["streams"]["filmeA"]["via"]), (10.0, "O2"))

    def test_inactive_route_follows_any_improvement(self):
        t = RoutingTable("O3")
        t.on_announce("O2", "O1", (EPOCH, 1), streams(7.0), 3.0, T0)
        t.on_announce("O4", "O1", (EPOCH, 1), streams(7.5, 2, "O2"), 2.0, T0)     # 9.5 < 10
        self.assertEqual(t.routes[FLOW]["upstream"], "O4")

    def test_switch_inside_stabilization_window_is_deferred(self):
        result = self.offer(5.0, now=T0 + 5)            # ronda 2 começa agora com uma cópia muito melhor
        self.assertTrue(result.recheck)
        self.assertEqual(self.t.routes[FLOW]["upstream"], "O2")
        result = self.t.reevaluate("O1", T0 + 5 + config.STABILIZATION_WINDOW)
        self.assertFalse(result.recheck)
        self.assertEqual(self.t.routes[FLOW]["upstream"], "O4")
        self.assertEqual(result.changes[0][:3], (FLOW, "O2", "O4"))

    def test_upstream_down_fails_over_immediately(self):
        self.offer(9.0, now=T0 + 0.05)                  # dentro da janela, pior do que a histerese pede
        changes = self.t.on_neighbor_down("O2")
        self.assertEqual(changes[0][:3], (FLOW, "O2", "O4"))
        self.assertEqual(self.t.routes[FLOW]["state"], "active")
        self.assertEqual(self.t.take_actions()[0][:2], (control.ACTIVATE, "O4"))

    def test_upstream_that_starts_using_me_is_dropped_immediately(self):
        self.offer(9.0, now=T0 + 5)
        # O O2 passou a ter o O3 como Origem: o caminho dele passa por mim, troca já (sem histerese)
        self.t.on_announce("O2", "O1", (EPOCH, 2), streams(12.0, 3, "O3"), 3.0, T0 + 5)
        self.assertEqual(self.t.routes[FLOW]["upstream"], "O4")

    def test_route_lost_while_active_sends_deactivate(self):
        self.t.on_neighbor_down("O2")
        self.assertNotIn(FLOW, self.t.routes)
        self.assertEqual([(a.kind, a.neighbor) for a in self.t.take_actions()], [(control.DEACTIVATE, "O2")])


class MakeBeforeBreakTest(unittest.TestCase):
    """O3 com a rota ativa pelo O2 (10 ms); o O4 passa a oferecer 6 ms e a rota troca para ele."""

    def setUp(self):
        self.t = RoutingTable("O3")
        self.t.on_announce("O2", "O1", (EPOCH, 1), streams(7.0), 3.0, T0)
        self.t.on_activate("O5", FLOW, T0)
        self.t.on_announce("O2", "O1", (EPOCH, 2), streams(7.0), 3.0, T0 + 5)
        self.now = T0 + 5 + config.STABILIZATION_WINDOW
        self.t.on_announce("O4", "O1", (EPOCH, 2), streams(4.0, 2, "O2"), 2.0, self.now)
        self.t.take_actions()

    def actions(self):
        return [(a.kind, a.neighbor) for a in self.t.take_actions()]

    def test_old_upstream_still_accepted_until_new_one_sends(self):
        self.assertEqual(self.t.routes[FLOW]["upstream"], "O4")
        self.assertEqual(self.t.data_from(FLOW, "O2"), (True, True))      # a antiga ainda manda
        self.assertEqual(self.actions(), [])
        self.assertEqual(self.t.data_from(FLOW, "O5"), (False, True))     # RPF continua a valer
        self.assertEqual(self.t.data_from(FLOW, "O4"), (True, True))      # 1.º pacote pela nova
        self.assertEqual(self.actions(), [(control.DEACTIVATE, "O2")])
        self.assertEqual(self.t.data_from(FLOW, "O2"), (False, False))    # troca terminada
        self.assertEqual(self.t.data_from(FLOW, "O4"), (True, False))

    def test_old_upstream_released_after_timeout(self):
        self.assertEqual(self.t.expire_switches(self.now + config.MBB_TIMEOUT - 0.1), [])
        self.assertEqual(self.t.expire_switches(self.now + config.MBB_TIMEOUT), [(FLOW, "O2")])
        self.assertEqual(self.actions(), [(control.DEACTIVATE, "O2")])
        self.assertEqual(self.t.data_from(FLOW, "O2"), (False, False))

    def test_failover_breaks_immediately(self):
        """A Origem caiu: não há nada a manter, a troca é imediata (como antes)."""
        t = RoutingTable("O3")
        t.on_announce("O2", "O1", (EPOCH, 1), streams(7.0), 3.0, T0)
        t.on_announce("O4", "O1", (EPOCH, 1), streams(9.0, 2, "O2"), 2.0, T0)
        t.on_activate("O5", FLOW, T0)
        t.take_actions()
        t.on_neighbor_down("O2", T0 + 1)
        self.assertEqual(t.routes[FLOW]["upstream"], "O4")
        self.assertEqual(t.switching, {})
        self.assertEqual([(a.kind, a.neighbor) for a in t.take_actions()],
                         [(control.ACTIVATE, "O4"), (control.DEACTIVATE, "O2")])

    def test_old_upstream_dies_during_switch(self):
        self.t.on_neighbor_down("O2", self.now + 0.1)
        self.assertEqual(self.t.switching, {})
        self.assertNotIn((control.DEACTIVATE, "O2"), self.actions())

    def test_flow_without_destinations_releases_both(self):
        self.t.on_deactivate("O5", FLOW)
        self.assertEqual(sorted(self.actions()), [(control.DEACTIVATE, "O2"), (control.DEACTIVATE, "O4")])
        self.assertEqual(self.t.switching, {})

    def test_old_upstream_that_starts_using_me_ends_the_switch(self):
        accepted, _ = self.t.on_activate("O2", FLOW, self.now + 0.1)
        self.assertTrue(accepted)
        self.assertEqual(self.t.switching, {})
        self.assertEqual(self.actions(), [])

    def test_switch_back_while_pending_keeps_both_sides_consistent(self):
        """Nova troca antes de terminar a primeira: a Origem por largar que não é a nova é largada já."""
        later = self.now + 10
        self.t.on_announce("O4", "O1", (EPOCH, 3), streams(4.0, 2, "O2"), 2.0, later)
        self.t.on_announce("O6", "O1", (EPOCH, 3), streams(1.0, 2, "O2"), 1.0, later + config.STABILIZATION_WINDOW)
        self.assertEqual(self.t.routes[FLOW]["upstream"], "O6")
        self.assertEqual(self.actions(), [(control.ACTIVATE, "O6"), (control.DEACTIVATE, "O2")])
        self.assertEqual(self.t.switching[FLOW][0], "O4")


class PingTargetsTest(unittest.TestCase):
    def setUp(self):
        self.net = TreeNetwork(SCENARIO2)
        self.net.flood()
        for client in ("O5", "O6"):
            self.net.tables[client].activate_local(FLOW)
        self.net.deliver()

    def test_ping_follows_the_tree(self):
        """Simula o PING: parte do servidor e segue os Destinos; cada nó só aceita da sua Origem."""
        reached, queue = {}, collections.deque([("O1", None, ["O1"])])
        while queue:
            node, came_from, path = queue.popleft()
            targets, reason = self.net.tables[node].ping_targets(FLOW, came_from)
            self.assertIsNone(reason)
            for target in targets:
                if target == LOCAL:
                    reached[node] = path
                else:
                    queue.append((target, node, path + [target]))
        self.assertEqual(reached, {"O5": ["O1", "O2", "O3", "O5"], "O6": ["O1", "O2", "O4", "O6"]})

    def test_ping_from_wrong_neighbor_is_dropped(self):
        targets, reason = self.net.tables["O3"].ping_targets(FLOW, "O4")
        self.assertIsNone(targets)
        self.assertIn("RPF", reason)

    def test_only_the_server_starts_a_ping(self):
        self.assertIsNone(self.net.tables["O3"].ping_targets(FLOW, None)[0])
        self.assertEqual(self.net.tables["O1"].ping_targets(FLOW, None), (["O2"], None))


# --- RoutingService (mensagens reais, NeighborManager falso) ---

class _FakeNeighbors:
    def __init__(self):
        self.sent = []
        self.handlers = {}
        self.up_listeners = []
        self.down_listeners = []

    def register_handler(self, msg_type, func):
        self.handlers[msg_type] = func

    def add_up_listener(self, func):
        self.up_listeners.append(func)

    def add_down_listener(self, func):
        self.down_listeners.append(func)

    def send_to(self, neighbor_id, msg):
        self.sent.append((neighbor_id, msg))
        return True

    def of_type(self, msg_type):
        return [(n, m) for n, m in self.sent if m["type"] == msg_type]


def make_service(node_id, up=()):
    state = NodeState(node_id)
    for neighbor_id in up:
        neighbor = Neighbor(neighbor_id, "10.0.0.1")
        neighbor.status = "up"
        state.neighbors[neighbor_id] = neighbor
    logger = logging.getLogger(f"ott.test.tree.{node_id}")
    logger.addHandler(logging.NullHandler())
    logger.propagate = False
    neighbors = _FakeNeighbors()
    return RoutingService(state, neighbors, Scheduler(logger), logger), neighbors


class PassiveBandwidthServiceTest(unittest.TestCase):
    """check_bandwidth: só os fluxos ativos recebidos por cada link contam na avaliação."""

    def test_saturated_upstream_link_is_penalized(self):
        service, _ = make_service("O3", up=("O2", "O5"))
        state = service.state
        streams = {"filmeA": {"cost": 2.0, "hops": 1, "active": False, "via": "O1"}}
        with state.lock:
            state.routing.on_announce("O2", "O1", (EPOCH, 1), streams, 3.0, 100.0)
            state.routing.on_activate("O5", "O1/filmeA", 100.0)
            self.assertEqual(state.routing.flows_by_upstream(), {"O2": {"O1/filmeA"}})
            metrics = {n: LinkMetrics(now=0.0) for n in ("O2", "O5")}
            state.link_metrics.update(metrics)
            t = 0.0
            while t < 5.0:                       # 13 quadros/s pelo O2, abaixo dos 20 esperados
                metrics["O2"].record_data_bytes(9000, t, "O1/filmeA")
                t += 1 / 13
        service.check_bandwidth(now=5.0)
        self.assertIsNotNone(metrics["O2"].available)
        self.assertIsNone(metrics["O5"].available)

    def test_activate_restarts_the_passive_window(self):
        # Um ACTIVATE (não renovação) para um vizinho esquece os pacotes antigos do fluxo nesse link
        service, neighbors = make_service("O3", up=("O2", "O5"))
        metrics = LinkMetrics(now=0.0)
        metrics.record_data_bytes(9000, 0.0, "O1/filmeA")
        service.state.link_metrics["O2"] = metrics
        service._send_actions([Action(control.ACTIVATE, "O2", "O1/filmeA", "mudança de Origem")])
        self.assertEqual(metrics.delivered_fraction({"O1/filmeA"}, 0.1), 0)
        metrics.record_data_bytes(9000, 0.2, "O1/filmeA")
        service._send_actions([Action(control.ACTIVATE, "O2", "O1/filmeA", RENEWAL)])
        self.assertGreater(metrics.delivered_fraction({"O1/filmeA"}, 0.3), 0)


class ServiceTest(unittest.TestCase):
    """O O3 com Origem O2 para O1/filmeA e o O5 a jusante."""

    def setUp(self):
        self.service, self.neighbors = make_service("O3", up=["O2", "O4", "O5"])
        announce = control.make_msg(control.ANNOUNCE, "O2", server="O1", epoch=EPOCH, seq=1, streams=streams(2.0))
        self.neighbors.handlers[control.ANNOUNCE]("O2", announce)
        self.neighbors.sent.clear()

    def handle(self, msg_type, src, **fields):
        self.neighbors.handlers[msg_type](src, control.make_msg(msg_type, src, **fields))

    def test_activate_is_propagated_to_the_upstream(self):
        self.handle(control.ACTIVATE, "O5", flow=FLOW)
        self.assertEqual([(n, m["flow"]) for n, m in self.neighbors.of_type(control.ACTIVATE)], [("O2", FLOW)])
        self.neighbors.sent.clear()
        self.service.refresh()
        self.assertEqual([n for n, _ in self.neighbors.of_type(control.ACTIVATE)], ["O2"])

    def test_invalid_activate_is_ignored(self):
        self.handle(control.ACTIVATE, "O5", flow=7)
        self.assertEqual(self.neighbors.sent, [])

    def test_ping_is_forwarded_with_the_path(self):
        self.handle(control.ACTIVATE, "O5", flow=FLOW)
        self.neighbors.sent.clear()
        self.handle(control.PING, "O2", server="O1", flow=FLOW, ping_id=1, ttl=5, path=["O1", "O2"])
        [(target, ping)] = self.neighbors.of_type(control.PING)
        self.assertEqual((target, ping["path"], ping["ttl"], ping["src"]), ("O5", ["O1", "O2", "O3"], 4, "O3"))

    def test_ping_not_from_upstream_is_dropped(self):
        self.handle(control.ACTIVATE, "O5", flow=FLOW)
        self.neighbors.sent.clear()
        self.handle(control.PING, "O4", server="O1", flow=FLOW, ping_id=1, ttl=5, path=["O1", "O4"])
        self.assertEqual(self.neighbors.of_type(control.PING), [])

    def test_ping_with_ttl_exhausted_is_dropped(self):
        self.handle(control.ACTIVATE, "O5", flow=FLOW)
        self.neighbors.sent.clear()
        self.handle(control.PING, "O2", server="O1", flow=FLOW, ping_id=1, ttl=1, path=["O1", "O2"])
        self.assertEqual(self.neighbors.of_type(control.PING), [])

    def test_ping_command_only_on_the_server(self):
        self.assertIn("só o servidor", self.service.start_ping(FLOW))
        server, neighbors = make_service("O1", up=["O2"])
        server.set_server({"filmeA": "a.Mjpeg"})
        neighbors.handlers[control.ACTIVATE]("O2", control.make_msg(control.ACTIVATE, "O2", flow=FLOW))
        server.start_ping(FLOW)
        [(target, ping)] = neighbors.of_type(control.PING)
        self.assertEqual((target, ping["path"], ping["ttl"]), ("O2", ["O1"], config.TTL))

    def test_new_neighbor_gets_current_announces(self):
        self.neighbors.up_listeners[0]("O4")
        [(target, announce)] = self.neighbors.of_type(control.ANNOUNCE)
        self.assertEqual((target, announce["server"], announce["streams"]["filmeA"]["via"]), ("O4", "O1", "O2"))

    def test_neighbor_down_fails_over_and_activates_the_new_upstream(self):
        announce = control.make_msg(control.ANNOUNCE, "O4", server="O1", epoch=EPOCH, seq=1,
                                    streams=streams(4.0, 2, "O2"))
        self.neighbors.handlers[control.ANNOUNCE]("O4", announce)
        self.handle(control.ACTIVATE, "O5", flow=FLOW)
        self.neighbors.sent.clear()
        self.neighbors.down_listeners[0]("O2", "teste")
        self.assertEqual([n for n, _ in self.neighbors.of_type(control.ACTIVATE)], ["O4"])

    def test_local_activation_command(self):
        self.assertEqual(self.service.activate_local(FLOW), f"{FLOW} pedido")
        self.assertEqual([n for n, _ in self.neighbors.of_type(control.ACTIVATE)], ["O2"])
        self.assertIn("ainda sem rota", self.service.activate_local("O9/outro"))
        self.assertEqual(self.service.deactivate_local(FLOW), f"{FLOW} largado")
        self.assertEqual([n for n, _ in self.neighbors.of_type(control.DEACTIVATE)], ["O2"])


# --- Integração: nós reais em 127.0.0.4x (TCP + probes), como em test_repair. Correr na VM ---

class _TreeNode(_TestNode):
    def __init__(self, test, index, control_port, probe_port, streams_=None):
        super().__init__(test, index, control_port, probe_port, run_scheduler=False)
        self.log_capture = _Lines()
        self.logger.setLevel(logging.DEBUG)
        self.logger.addHandler(self.log_capture)
        self.routing = RoutingService(self.state, self.manager, self.scheduler, self.logger)
        if streams_:
            self.routing.set_server(streams_)
        self.routing.start()
        self.scheduler.start()

    def route(self, flow=FLOW):
        with self.state.lock:
            route = self.state.routing.routes.get(flow)
            return None if route is None else dict(route, destinations=dict(route["destinations"]))

    def destinations(self, flow=FLOW):
        route = self.route(flow)
        return set() if route is None else set(route["destinations"])

    def logged(self, text):
        return any(text in line for line in self.log_capture.lines)


class TreeIntegrationTest(unittest.TestCase):
    """O1 (servidor) - O2, O2 - O3, O2 - O4: a árvore forma-se, o PING segue-a e repara-se ao cair um ramo."""

    def setUp(self):
        self.control_port = free_port()
        self.probe_port = free_udp_port()
        self.nodes = []
        self.o1 = self.make_node(1, {"filmeA": "a.Mjpeg"})
        self.o2, self.o3, self.o4 = (self.make_node(i) for i in (2, 3, 4))
        for a, b in [(self.o1, self.o2), (self.o2, self.o3), (self.o2, self.o4)]:
            self.assertTrue(a.manager.connect_to(b.id, b.ip))
            self.assertTrue(wait_until(lambda: b.state.get_neighbor(a.id) is not None))
        self.o1.routing.send_local_announce()
        self.assertTrue(wait_until(lambda: self.o3.route() and self.o4.route()), self.diagnose())

    def tearDown(self):
        for node in self.nodes:
            node.stop()

    def make_node(self, index, streams_=None):
        node = _TreeNode(self, index, self.control_port, self.probe_port, streams_)
        self.nodes.append(node)
        return node

    def diagnose(self):
        return "\n" + "\n".join(f"--- {n.id}\n" + "\n".join(n.log_capture.lines[-30:]) for n in self.nodes)

    def test_tree_forms_and_ping_follows_it(self):
        self.o3.routing.activate_local(FLOW)
        self.o4.routing.activate_local(FLOW)
        self.assertTrue(wait_until(lambda: self.o2.destinations() == {"O3", "O4"}
                                   and self.o1.destinations() == {"O2"}), self.diagnose())
        self.assertEqual(self.o1.route()["state"], "active")
        self.o1.routing.start_ping(FLOW)
        for node in (self.o3, self.o4):
            text = f"chegou ao cliente local: caminho O1 > O2 > {node.id}"
            self.assertTrue(wait_until(lambda: node.logged(text)), self.diagnose())

    def test_new_neighbor_gets_routes_without_waiting_for_a_round(self):
        o5 = self.make_node(5)
        self.assertTrue(self.o4.manager.connect_to(o5.id, o5.ip))
        self.assertTrue(wait_until(lambda: o5.route() is not None), self.diagnose())
        self.assertEqual(o5.route()["upstream"], "O4")

    def test_crashed_branch_leaves_the_tree(self):
        self.o3.routing.activate_local(FLOW)
        self.assertTrue(wait_until(lambda: self.o1.destinations() == {"O2"}), self.diagnose())
        self.o3.stop()
        self.nodes.remove(self.o3)
        # O O2 deteta a queda (fecho do TCP), o ramo fica sem Destinos e é podado até ao servidor
        self.assertTrue(wait_until(lambda: self.o1.destinations() == set()), self.diagnose())
        self.assertEqual(self.o2.route()["state"], "inactive")


class SchedulerCallLaterTest(unittest.TestCase):
    def test_runs_once(self):
        import threading
        logger = logging.getLogger("ott.test.tree.scheduler")
        logger.addHandler(logging.NullHandler())
        logger.propagate = False
        scheduler = Scheduler(logger)
        calls, done = [], threading.Event()
        scheduler.call_later("uma vez", 0.05, lambda: (calls.append(1), done.set()))
        scheduler.start()
        try:
            self.assertTrue(done.wait(1.0))
            threading.Event().wait(0.15)
            self.assertEqual(calls, [1])
            self.assertEqual(scheduler._tasks, [])
        finally:
            scheduler.stop()


if __name__ == "__main__":
    unittest.main()
