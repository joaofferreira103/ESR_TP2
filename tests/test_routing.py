"""Testes da RoutingTable (Fase 3a): regras do ANNOUNCE, escolha da Origem e flooding, sem rede."""

import collections
import logging
import random
import unittest

from ott import config
from ott.node import parse_streams
from ott.protocol import control
from ott.protocol.control import ProtocolError
from ott.routing import RoutingService, RoutingTable, flow_name, parse_announce
from ott.scheduler import Scheduler
from ott.state import Neighbor, NodeState

EPOCH = 1_000_000
T0 = 100.0


def streams(cost, hops=0, via=None, names=("filmeA",)):
    """Campo streams de um anúncio, com o mesmo custo para todas as streams."""
    return {s: {"cost": cost, "hops": hops, "active": False, "via": via} for s in names}


def valid_msg(**overrides):
    msg = {"v": 1, "type": "ANNOUNCE", "src": "O2", "server": "O1", "epoch": EPOCH, "seq": 1,
           "streams": streams(2.0, 1, "O1")}
    msg.update(overrides)
    return msg


class ParseAnnounceTest(unittest.TestCase):
    def test_valid(self):
        server, round_, parsed = parse_announce(valid_msg())
        self.assertEqual(server, "O1")
        self.assertEqual(round_, (EPOCH, 1))
        self.assertEqual(parsed["filmeA"], {"cost": 2.0, "hops": 1, "active": False, "via": "O1"})

    def test_cost_int_becomes_float(self):
        _, _, parsed = parse_announce(valid_msg(streams=streams(3)))
        self.assertIsInstance(parsed["filmeA"]["cost"], float)

    def test_invalid(self):
        bad = [
            valid_msg(server=""),
            valid_msg(server=5),
            valid_msg(seq=-1),
            valid_msg(seq=True),            # bool é int em Python
            valid_msg(epoch=1.5),
            valid_msg(streams={}),
            valid_msg(streams=[]),
            valid_msg(streams={"a/b": streams(1)["filmeA"]}),
            valid_msg(streams={"filmeA": "x"}),
            valid_msg(streams=streams(-1)),
            valid_msg(streams=streams(float("inf"))),
            valid_msg(streams=streams(float("nan"))),
            valid_msg(streams=streams(1, hops=-1)),
            valid_msg(streams=streams(1, via=7)),
            valid_msg(streams={"filmeA": {"cost": 1, "hops": 1, "active": "não", "via": None}}),
        ]
        for msg in bad:
            with self.subTest(msg=msg):
                with self.assertRaises(ProtocolError):
                    parse_announce(msg)


class OnAnnounceTest(unittest.TestCase):
    """Nó O3 do cenário 2: vizinhos O2 e O4, servidor O1."""

    def setUp(self):
        self.t = RoutingTable("O3")
        self.flow = flow_name("O1", "filmeA")

    def announce(self, neighbor, cost, link, seq=1, via="O1", hops=1, epoch=EPOCH, now=T0, names=("filmeA",)):
        return self.t.on_announce(neighbor, "O1", (epoch, seq), streams(cost, hops, via, names), link, now)

    def test_first_announce_creates_inactive_route(self):
        result = self.announce("O2", 2.0, 3.0)
        self.assertTrue(result.accepted)
        route = self.t.routes[self.flow]
        self.assertEqual((route["upstream"], route["cost"], route["hops"]), ("O2", 5.0, 2))
        self.assertEqual((route["state"], route["destinations"]), ("inactive", {}))
        self.assertEqual(result.changes[0].new_upstream, "O2")
        # O anúncio reenviado é o DESTE nó: custo e saltos da sua rota, via = a sua Origem
        self.assertEqual(result.forward["streams"]["filmeA"],
                         {"cost": 5.0, "hops": 2, "active": False, "via": "O2"})
        self.assertEqual((result.forward["server"], result.forward["seq"]), ("O1", 1))

    def test_worse_copy_is_stored_but_not_forwarded(self):
        """D2: a cópia pior fica guardada como alternativa; D3: o anúncio do nó não muda, não reenvia."""
        self.announce("O2", 2.0, 3.0)
        result = self.announce("O4", 4.0, 2.0, via="O2", hops=2)
        self.assertTrue(result.accepted)
        self.assertIsNone(result.forward)
        self.assertEqual(result.changes, [])
        self.assertEqual(self.t.candidates["O1"]["O4"]["streams"]["filmeA"]["cost"], 6.0)
        self.assertEqual(self.t.routes[self.flow]["upstream"], "O2")

    def test_better_copy_same_round_changes_origin_and_forwards(self):
        self.announce("O4", 4.0, 2.0, via="O2", hops=2)     # chega primeiro a pior: 6
        result = self.announce("O2", 2.0, 3.0)              # depois a melhor: 5
        self.assertEqual(self.t.routes[self.flow]["upstream"], "O2")
        self.assertEqual(result.forward["streams"]["filmeA"]["cost"], 5.0)
        self.assertEqual(result.changes[0][:3], (self.flow, "O4", "O2"))

    def test_same_copy_twice_is_not_forwarded(self):
        self.announce("O2", 2.0, 3.0)
        self.assertIsNone(self.announce("O2", 2.0, 3.0).forward)

    def test_new_round_is_always_forwarded(self):
        self.announce("O2", 2.0, 3.0, seq=1)
        result = self.announce("O2", 2.0, 3.0, seq=2)
        self.assertIsNotNone(result.forward)
        self.assertEqual(result.forward["seq"], 2)

    def test_old_round_is_ignored(self):
        self.announce("O2", 2.0, 3.0, seq=5)
        result = self.announce("O4", 1.0, 1.0, seq=4)
        self.assertFalse(result.accepted)
        self.assertNotIn("O4", self.t.candidates["O1"])

    def test_new_round_with_worse_cost_is_accepted(self):
        """O link O2->O3 piora: a ronda nova traz um custo pior e é aceite, e a Origem passa ao O4."""
        self.announce("O2", 2.0, 3.0, seq=1)
        self.announce("O4", 4.0, 2.0, seq=1, via="O2", hops=2)
        result = self.announce("O2", 2.0, 20.0, seq=2)
        self.assertTrue(result.accepted)
        self.assertEqual(self.t.candidates["O1"]["O2"]["streams"]["filmeA"]["cost"], 22.0)
        route = self.t.routes[self.flow]
        self.assertEqual((route["upstream"], route["cost"]), ("O4", 6.0))

    def test_restarted_server_new_epoch_is_accepted(self):
        """D6: o servidor reinicia e volta ao seq 1, mas com um epoch maior: é uma ronda mais recente."""
        self.announce("O2", 2.0, 3.0, seq=50)
        result = self.announce("O2", 2.0, 3.0, seq=1, epoch=EPOCH + 1)
        self.assertTrue(result.accepted)
        self.assertEqual(self.t.rounds["O1"], (EPOCH + 1, 1))

    def test_candidate_via_me_is_stored_but_not_used(self):
        """O O4 recebe pelo O3: escolher o O4 como Origem do O3 criava o ciclo O3 -> O4 -> O3."""
        self.announce("O4", 1.0, 1.0, via="O3", hops=3)
        self.assertIn("O4", self.t.candidates["O1"])
        self.assertNotIn(self.flow, self.t.routes)
        self.announce("O2", 2.0, 3.0)
        self.assertEqual(self.t.routes[self.flow]["upstream"], "O2")

    def test_tie_is_broken_by_smallest_neighbor_id(self):
        self.announce("O4", 3.0, 2.0, via="O2", hops=2)
        self.announce("O2", 2.0, 3.0)
        self.assertEqual(self.t.routes[self.flow]["upstream"], "O2")

    def test_server_ignores_its_own_announce(self):
        t = RoutingTable("O1")
        result = t.on_announce("O2", "O1", (EPOCH, 1), streams(2.0, 1, "O1"), 2.0, T0)
        self.assertFalse(result.accepted)
        self.assertEqual(t.candidates, {})

    def test_one_route_per_stream(self):
        self.announce("O2", 2.0, 3.0, names=("filmeA", "filmeB"))
        self.assertEqual(set(self.t.routes), {"O1/filmeA", "O1/filmeB"})

    def test_stream_no_longer_announced_is_removed(self):
        self.announce("O2", 2.0, 3.0, seq=1, names=("filmeA", "filmeB"))
        result = self.announce("O2", 2.0, 3.0, seq=2, names=("filmeA",))
        self.assertNotIn("O1/filmeB", self.t.routes)
        self.assertIn(("O1/filmeB", "O2", None), [c[:3] for c in result.changes])


class NeighborDownAndExpiryTest(unittest.TestCase):
    def setUp(self):
        self.t = RoutingTable("O3")
        self.t.on_announce("O2", "O1", (EPOCH, 1), streams(2.0, 1, "O1"), 3.0, T0)
        self.t.on_announce("O4", "O1", (EPOCH, 1), streams(4.0, 2, "O2"), 2.0, T0 + 1)

    def test_neighbor_down_switches_to_remaining_candidate(self):
        changes = self.t.on_neighbor_down("O2")
        route = self.t.routes["O1/filmeA"]
        self.assertEqual((route["upstream"], route["cost"]), ("O4", 6.0))
        self.assertEqual(changes[0][:3], ("O1/filmeA", "O2", "O4"))
        self.assertNotIn("O2", self.t.candidates["O1"])

    def test_last_neighbor_down_forgets_server(self):
        self.t.on_neighbor_down("O2")
        changes = self.t.on_neighbor_down("O4")
        self.assertEqual((self.t.candidates, self.t.routes, self.t.rounds), ({}, {}, {}))
        self.assertEqual(changes[0][:3], ("O1/filmeA", "O4", None))

    def test_unknown_neighbor_down_changes_nothing(self):
        self.assertEqual(self.t.on_neighbor_down("O9"), [])

    def test_expiry(self):
        # O2 atualizado em T0, O4 em T0 + 1
        self.assertEqual(self.t.expire(T0 + config.SERVER_EXPIRY), [])      # ainda não passou
        self.t.expire(T0 + config.SERVER_EXPIRY + 0.5)                       # expira só o O2
        self.assertEqual(set(self.t.candidates["O1"]), {"O4"})
        self.assertEqual(self.t.routes["O1/filmeA"]["upstream"], "O4")
        self.t.expire(T0 + 1 + config.SERVER_EXPIRY + 0.5)                   # expira o O4: servidor esquecido
        self.assertEqual((self.t.candidates, self.t.routes), ({}, {}))

    def test_after_forgetting_server_new_round_is_accepted_again(self):
        self.t.expire(T0 + 100)
        result = self.t.on_announce("O2", "O1", (EPOCH, 1), streams(2.0, 1, "O1"), 3.0, T0 + 100)
        self.assertTrue(result.accepted)
        self.assertIsNotNone(result.forward)


class LocalServerTest(unittest.TestCase):
    def test_local_announces(self):
        t = RoutingTable("O1")
        t.set_local_server(EPOCH, ["filmeB", "filmeA"])
        first = t.next_local_announce()
        second = t.next_local_announce()
        self.assertEqual((first["seq"], second["seq"]), (1, 2))
        self.assertEqual(second["streams"]["filmeA"], {"cost": 0.0, "hops": 0, "active": False, "via": None})
        self.assertEqual(t.current_announces(), [second])

    def test_current_announces_follow_current_routes(self):
        t = RoutingTable("O3")
        t.on_announce("O2", "O1", (EPOCH, 1), streams(2.0, 1, "O1"), 3.0, T0)
        t.on_announce("O4", "O1", (EPOCH, 1), streams(4.0, 2, "O2"), 2.0, T0)
        t.on_neighbor_down("O2")
        [announce] = t.current_announces()
        self.assertEqual(announce["streams"]["filmeA"]["via"], "O4")


# --- Simulação do flooding (sem rede) ---

# Cenário 2 do enunciado, com o custo de cada link (igual nos dois sentidos)
SCENARIO2 = {("O1", "O2"): 2.0, ("O2", "O3"): 3.0, ("O2", "O4"): 2.0,
             ("O3", "O4"): 2.0, ("O3", "O5"): 2.0, ("O4", "O6"): 2.0}


class Network:
    """Vários nós com uma RoutingTable cada.

    Tal como o transporte de controlo (TCP), cada link entrega as suas mensagens por ordem. O que
    varia é a ordem ENTRE links: "fifo" (global), "lifo" (o link com a mensagem mais recente primeiro)
    ou "random" (um link ao acaso).
    """

    def __init__(self, links, order="fifo", seed=0):
        self.links = dict(links)
        self.tables = {}
        for a, b in links:
            self.tables.setdefault(a, RoutingTable(a))
            self.tables.setdefault(b, RoutingTable(b))
        self.order = order
        self.rng = random.Random(seed)
        self.sent = 0

    def neighbors(self, node):
        return sorted({b for a, b in self.links if a == node} | {a for a, b in self.links if b == node})

    def cost(self, a, b):
        return self.links.get((a, b), self.links.get((b, a)))

    def flood(self, server, streams_=("filmeA",)):
        t = self.tables[server]
        if t.local is None:
            t.set_local_server(EPOCH, streams_)
        links = collections.OrderedDict()   # (src, dst) -> fila FIFO desse link
        stamp = 0                           # ordem global de envio, para "fifo" e "lifo"

        def send(src, dst, announce):
            nonlocal stamp
            stamp += 1
            links.setdefault((src, dst), collections.deque()).append((stamp, announce))

        first = t.next_local_announce()
        for n in self.neighbors(server):
            send(server, n, first)
        while links:
            busy = [link for link, q in links.items() if q]
            if not busy:
                break
            if self.order == "lifo":
                link = max(busy, key=lambda l: links[l][-1][0])
            elif self.order == "random":
                link = self.rng.choice(busy)
            else:
                link = min(busy, key=lambda l: links[l][0][0])
            src, dst = link
            _, announce = links[link].popleft()
            self.sent += 1
            self.assertion_guard()
            result = self.tables[dst].on_announce(src, announce["server"], (announce["epoch"], announce["seq"]),
                                                  announce["streams"], self.cost(src, dst), T0)
            if result.forward is not None:
                for n in self.neighbors(dst):
                    if n != src:
                        send(dst, n, result.forward)

    def assertion_guard(self):
        if self.sent > 1000:
            raise AssertionError("o flooding não terminou")

    def origin(self, node, flow="O1/filmeA"):
        route = self.tables[node].routes.get(flow)
        return None if route is None else (route["upstream"], route["cost"], route["hops"])


class FloodingTest(unittest.TestCase):
    EXPECTED = {"O2": ("O1", 2.0, 1), "O3": ("O2", 5.0, 2), "O4": ("O2", 4.0, 2),
                "O5": ("O3", 7.0, 3), "O6": ("O4", 6.0, 3)}

    def check_routes(self, net):
        for node, expected in self.EXPECTED.items():
            self.assertEqual(net.origin(node), expected, node)

    def check_no_loops(self, net, flow="O1/filmeA"):
        """Seguindo as Origens chega-se sempre ao servidor, com o custo a descer em cada salto."""
        for start in net.tables:
            node, seen = start, set()
            while node != "O1":
                self.assertNotIn(node, seen, f"ciclo a partir de {start}")
                seen.add(node)
                route = net.tables[node].routes.get(flow)
                self.assertIsNotNone(route, f"{node} sem rota")
                node = route["upstream"]

    def test_routes_with_different_delivery_orders(self):
        for order, seed in [("fifo", 0), ("lifo", 0)] + [("random", s) for s in range(20)]:
            with self.subTest(order=order, seed=seed):
                net = Network(SCENARIO2, order, seed)
                net.flood("O1")
                self.check_routes(net)
                self.check_no_loops(net)

    def test_second_round_converges_to_same_routes(self):
        net = Network(SCENARIO2)
        net.flood("O1")
        net.flood("O1")
        self.check_routes(net)
        self.assertEqual(net.tables["O5"].rounds["O1"], (EPOCH, 2))

    def test_link_gets_worse_route_moves(self):
        """O link O2-O3 passa de 3 para 20: na ronda seguinte o O3 recebe pelo O4."""
        net = Network(SCENARIO2)
        net.flood("O1")
        net.links[("O2", "O3")] = 20.0
        net.flood("O1")
        self.assertEqual(net.origin("O3"), ("O4", 6.0, 3))
        self.assertEqual(net.origin("O5"), ("O3", 8.0, 4))
        self.check_no_loops(net)

    def test_hops_only_costs_give_fewest_hops(self):
        """Com todos os links ao mesmo custo (modo "hops"), as rotas são as de menos saltos."""
        net = Network({link: config.HOP_COST for link in SCENARIO2})
        net.flood("O1")
        for node, hops in {"O2": 1, "O3": 2, "O4": 2, "O5": 3, "O6": 3}.items():
            self.assertEqual(net.origin(node)[2], hops, node)
        self.check_no_loops(net)

    def test_two_servers_are_independent(self):
        net = Network(SCENARIO2)
        net.flood("O1", ("filmeA", "filmeB"))
        net.flood("O6", ("filmeC", "filmeD"))
        self.check_routes(net)
        self.assertEqual(net.origin("O1", "O6/filmeC"), ("O2", 6.0, 3))
        self.assertEqual(net.origin("O5", "O6/filmeD"), ("O3", 6.0, 3))
        self.assertEqual(len(net.tables["O3"].routes), 4)

    def test_flood_message_count_is_bounded(self):
        """Cada nó só reenvia quando o seu anúncio muda: poucas mensagens por ronda."""
        net = Network(SCENARIO2)
        net.flood("O1")
        # 6 links: no máximo uma mensagem por sentido de cada link e por melhoria; aqui chegam 6
        self.assertLessEqual(net.sent, 2 * len(SCENARIO2))


# --- RoutingService (passo 2: papel servidor) ---

class _FakeNeighbors:
    """NeighborManager falso: só regista o que se envia."""

    def __init__(self):
        self.sent = []      # (vizinho, mensagem)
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


def make_service(node_id, up=()):
    state = NodeState(node_id)
    for neighbor_id in up:
        neighbor = Neighbor(neighbor_id, "10.0.0.1")
        neighbor.status = "up"
        state.neighbors[neighbor_id] = neighbor
    logger = logging.getLogger(f"ott.test.routing.{node_id}")
    logger.addHandler(logging.NullHandler())
    logger.propagate = False
    neighbors = _FakeNeighbors()
    return RoutingService(state, neighbors, Scheduler(logger), logger), neighbors


class ServerAnnounceTest(unittest.TestCase):
    def test_announce_sent_to_every_up_neighbor(self):
        service, neighbors = make_service("O1", up=["O2", "O3"])
        service.set_server({"filmeA": "a.Mjpeg", "filmeB": "b.Mjpeg"})
        service.send_local_announce()
        self.assertEqual(sorted(n for n, _ in neighbors.sent), ["O2", "O3"])
        msg = neighbors.sent[0][1]
        control.validate(msg)
        self.assertEqual((msg["type"], msg["src"], msg["server"], msg["seq"]), ("ANNOUNCE", "O1", "O1", 1))
        # A mensagem enviada é aceite pela validação do lado de quem a recebe
        _, _, parsed = parse_announce(msg)
        self.assertEqual(set(parsed), {"filmeA", "filmeB"})

    def test_seq_grows_even_without_neighbors(self):
        service, neighbors = make_service("O1")
        service.set_server({"filmeA": "a.Mjpeg"})
        service.send_local_announce()
        service.send_local_announce()
        self.assertEqual(neighbors.sent, [])
        self.assertEqual(service.state.routing.local["seq"], 2)

    def test_not_a_server_by_default(self):
        service, _ = make_service("O2")
        self.assertFalse(service.is_server)


class ReceiveAnnounceTest(unittest.TestCase):
    """Passo 3: o O2 recebe o anúncio do O1 e reenvia-o ao O3 e ao O4 (nunca de volta ao O1)."""

    def setUp(self):
        self.service, self.neighbors = make_service("O2", up=["O1", "O3", "O4"])
        self.handler = self.neighbors.handlers[control.ANNOUNCE]
        self.msg = control.make_msg(control.ANNOUNCE, "O1", server="O1", epoch=EPOCH, seq=1,
                                    streams=streams(0.0, 0, None))

    def test_announce_forwarded_to_all_except_sender(self):
        self.handler("O1", self.msg)
        self.assertEqual(sorted(n for n, _ in self.neighbors.sent), ["O3", "O4"])
        sent = self.neighbors.sent[0][1]
        # Sem métricas do link O1->O2 ainda: custo conservador; via = a Origem do O2
        self.assertEqual(sent["streams"]["filmeA"],
                         {"cost": config.DEFAULT_LINK_COST, "hops": 1, "active": False, "via": "O1"})
        self.assertEqual(sent["src"], "O2")
        self.assertEqual(self.service.state.routing.routes["O1/filmeA"]["upstream"], "O1")

    def test_same_announce_again_is_not_forwarded(self):
        self.handler("O1", self.msg)
        self.neighbors.sent.clear()
        self.handler("O1", self.msg)
        self.assertEqual(self.neighbors.sent, [])

    def test_invalid_announce_is_ignored(self):
        bad = dict(self.msg, seq=-1)
        self.handler("O1", bad)         # não lança: a ligação ao vizinho mantém-se
        self.assertEqual(self.neighbors.sent, [])
        self.assertEqual(self.service.state.routing.routes, {})


class ParseStreamsTest(unittest.TestCase):
    def test_valid(self):
        self.assertEqual(parse_streams("filmeA=videos/a.Mjpeg, filmeB = b.Mjpeg"),
                         {"filmeA": "videos/a.Mjpeg", "filmeB": "b.Mjpeg"})

    def test_invalid(self):
        for text in ["", "filmeA", "filmeA=", "=a.Mjpeg", "a/b=x.Mjpeg", "filmeA=x,filmeA=y"]:
            with self.subTest(text=text):
                with self.assertRaises(ValueError):
                    parse_streams(text)


if __name__ == "__main__":
    unittest.main()
