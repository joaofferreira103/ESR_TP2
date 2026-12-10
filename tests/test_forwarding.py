"""Testes do plano de dados (Fase 4): RPF, TTL, replicação pelos Destinos, entrega local e servidor."""

import logging
import os
import tempfile
import unittest

from ott import config
from ott.forwarding import DataPlane
from ott.protocol.data import pack_data, unpack_data
from ott.routing import LOCAL
from ott.server import StreamServer
from ott.state import Neighbor, NodeState

FLOW = "O1/filmeA"
IPS = {"O1": "10.0.0.1", "O3": "10.0.0.3", "O4": "10.0.0.4"}


def logger():
    log = logging.getLogger("ott.test.forwarding")
    log.addHandler(logging.NullHandler())
    log.propagate = False
    return log


def make_plane(node_id, upstream, destinations):
    """Nó com uma rota ativa para FLOW e vizinhos "up". O envio é substituído por uma lista."""
    state = NodeState(node_id)
    for neighbor_id, ip in IPS.items():
        neighbor = Neighbor(neighbor_id, ip)
        neighbor.status = "up"
        state.neighbors[neighbor_id] = neighbor
    state.routing.routes[FLOW] = {"server": "O1", "stream": "filmeA", "upstream": upstream, "cost": 1.0,
                                  "hops": 1, "destinations": {d: None for d in destinations},
                                  "state": "active" if destinations else "inactive"}
    plane = DataPlane(state, logger())
    plane.sent = []
    plane._send_bytes = lambda packet, ip: plane.sent.append((ip, unpack_data(packet)))
    return plane


def packet(src="O1", seq=1, ttl=config.TTL, flow=FLOW):
    return pack_data(src, flow, seq, 123, ttl, f"pacote {seq}".encode())


class ForwardingTest(unittest.TestCase):
    def test_replicates_to_every_destination(self):
        """O O2 recebe do O1 (a sua Origem) e envia uma cópia ao O3 e outra ao O4, como no enunciado."""
        plane = make_plane("O2", "O1", ["O3", "O4"])
        plane.handle_packet(packet(ttl=16))
        self.assertEqual([ip for ip, _ in plane.sent], [IPS["O3"], IPS["O4"]])
        copy = plane.sent[0][1]
        self.assertEqual((copy.src, copy.ttl, copy.seq, copy.payload), ("O2", 15, 1, b"pacote 1"))
        self.assertEqual(plane.stats()[FLOW]["forwarded"], 2)

    def test_rpf_drops_packet_not_from_origin(self):
        plane = make_plane("O2", "O1", ["O3", "O4"])
        plane.handle_packet(packet(src="O3"))
        self.assertEqual(plane.sent, [])
        self.assertEqual(plane.stats()[FLOW]["rpf"], 1)

    def test_unknown_flow_is_dropped(self):
        plane = make_plane("O2", "O1", ["O3"])
        plane.handle_packet(packet(flow="O9/outro"))
        self.assertEqual(plane.sent, [])
        self.assertEqual(plane.stats()["O9/outro"]["no_route"], 1)

    def test_ttl_zero_is_delivered_locally_but_not_forwarded(self):
        plane = make_plane("O3", "O1", ["O4", LOCAL])
        plane.handle_packet(packet(ttl=0))
        self.assertEqual(plane.sent, [])
        self.assertEqual(plane.local_queue.get_nowait().seq, 1)
        self.assertEqual(plane.stats()[FLOW]["ttl"], 1)

    def test_no_destinations_no_traffic(self):
        plane = make_plane("O2", "O1", [])
        plane.handle_packet(packet())
        self.assertEqual(plane.sent, [])

    def test_invalid_packet_is_ignored(self):
        plane = make_plane("O2", "O1", ["O3"])
        plane.handle_packet(b"lixo")
        self.assertEqual((plane.sent, plane.stats()), ([], {}))


class MakeBeforeBreakDataTest(unittest.TestCase):
    """O3 a trocar de Origem do O1 para o O4: aceita as duas, sem repetir pacotes, até a nova mandar."""

    def setUp(self):
        self.plane = make_plane("O3", "O4", [LOCAL])
        self.plane.state.routing.switching[FLOW] = ("O1", 100.0)
        self.calls = []
        self.plane.on_actions = lambda: self.calls.append(self.plane.state.routing.take_actions())

    def test_both_paths_accepted_and_duplicates_dropped(self):
        self.plane.handle_packet(packet(src="O1", seq=10))
        self.plane.handle_packet(packet(src="O1", seq=11))
        self.assertEqual(self.calls, [])
        self.plane.handle_packet(packet(src="O4", seq=10))      # caminho novo mais lento: repetido
        self.plane.handle_packet(packet(src="O4", seq=12))
        stats = self.plane.stats()[FLOW]
        self.assertEqual((stats["delivered"], stats["duplicate"], stats["lost"]), (3, 1, 0))
        [[action]] = self.calls
        self.assertEqual((action.kind, action.neighbor), ("DEACTIVATE", "O1"))
        self.plane.handle_packet(packet(src="O1", seq=13))      # troca terminada: RPF normal
        self.assertEqual(self.plane.stats()[FLOW]["rpf"], 1)


class LocalDeliveryTest(unittest.TestCase):
    def test_gaps_count_as_lost_and_late_packets_are_dropped(self):
        plane = make_plane("O5", "O1", [LOCAL])
        for seq in (1, 2, 5, 4, 5, 6):
            plane.handle_packet(packet(seq=seq))
        delivered = []
        while not plane.local_queue.empty():
            delivered.append(plane.local_queue.get_nowait().seq)
        self.assertEqual(delivered, [1, 2, 5, 6])
        stats = plane.stats()[FLOW]
        self.assertEqual((stats["delivered"], stats["lost"], stats["late"]), (4, 2, 2))

    def test_server_restart_restarts_the_count(self):
        """Servidor reiniciado (seq volta a 1): os pacotes novos são entregues, não descartados como atrasados."""
        plane = make_plane("O5", "O1", [LOCAL])
        for seq in (500, 501, 1, 2):
            plane.handle_packet(packet(seq=seq))
        delivered = []
        while not plane.local_queue.empty():
            delivered.append(plane.local_queue.get_nowait().seq)
        self.assertEqual(delivered, [500, 501, 1, 2])
        stats = plane.stats()[FLOW]
        self.assertEqual((stats["lost"], stats["late"]), (0, 0))

    def test_full_queue_drops_oldest(self):
        plane = make_plane("O5", "O1", [LOCAL])
        for seq in range(1, config.LOCAL_QUEUE_MAX + 3):
            plane.handle_packet(packet(seq=seq))
        self.assertEqual(plane.local_queue.qsize(), config.LOCAL_QUEUE_MAX)
        self.assertEqual(plane.local_queue.get_nowait().seq, 3)


class ServerTest(unittest.TestCase):
    def test_sends_only_while_flow_has_destinations(self):
        """Sem clientes não há tráfego, e o seq só avança quando um pacote sai."""
        plane = make_plane("O1", None, [])
        with tempfile.TemporaryDirectory() as tmp:
            video = os.path.join(tmp, "a.Mjpeg")
            with open(video, "wb") as f:
                f.write(b"00005quadr")       # formato do livro: 1 quadro de 5 bytes
            server = StreamServer(plane.state, plane, logger(), {"filmeA": video})
        server.tick()
        self.assertEqual(plane.sent, [])
        plane.state.routing.routes[FLOW]["destinations"]["O3"] = None
        server.tick()
        server.tick()
        self.assertEqual([p.seq for _, p in plane.sent], [1, 2])
        sent = plane.sent[0][1]
        self.assertEqual((sent.src, sent.ttl, sent.payload), ("O1", config.TTL, b"quadr"))

if __name__ == "__main__":
    unittest.main()
