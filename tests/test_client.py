"""Testes do leitor do cliente (Fase 5): buffer de reprodução, ritmo do seq, interrupções e métricas QoE."""

import logging
import queue
import unittest

from ott import config
from ott.client import BUFFERING, IDLE, PLAYING, ClientService, Player, qoe_text
from ott.forwarding import LocalPacket
from ott.state import NodeState

FLOW = "O1/filmeA"
TICK = 0.05     # s, um quadro a cada 50 ms


def pkt(seq, flow=FLOW, arrival=None, timestamp_ms=None):
    """Pacote com chegada e timestamp "perfeitos" (um a cada 50 ms), a não ser que se indiquem outros."""
    arrival = seq * TICK if arrival is None else arrival
    timestamp_ms = seq * 50 if timestamp_ms is None else timestamp_ms
    return LocalPacket(flow, seq, timestamp_ms, f"quadro {seq}".encode(), arrival)


def frame(seq):
    return f"quadro {seq}".encode()


class PlayerTest(unittest.TestCase):
    def setUp(self):
        self.player = Player(buffer_frames=5)
        self.player.start(FLOW, now=0.0)

    def feed(self, seqs):
        for seq in seqs:
            self.player.receive(pkt(seq))

    def ticks(self, n, start=1.0):
        return [self.player.tick(start + i * TICK) for i in range(n)]

    def test_idle_shows_nothing(self):
        player = Player()
        player.receive(pkt(1))
        self.assertIsNone(player.tick(0.0))
        self.assertEqual(player.state, IDLE)
        self.assertEqual(player.received, 0)

    def test_waits_for_full_buffer_then_plays_in_order(self):
        self.feed(range(1, 5))
        self.assertIsNone(self.player.tick(0.5))           # 4 quadros: ainda a encher
        self.assertEqual(self.player.state, BUFFERING)
        self.feed([5])
        self.assertEqual(self.ticks(5), [frame(s) for s in range(1, 6)])
        self.assertEqual(self.player.state, PLAYING)
        self.assertAlmostEqual(self.player.first_frame_delay, 1.0)

    def test_ignores_other_flows(self):
        self.feed(range(1, 6))
        self.player.receive(pkt(6, flow="O1/filmeB"))
        self.assertEqual(self.player.received, 5)

    def test_lost_frame_freezes_one_tick_without_using_the_buffer(self):
        """Perde-se o 3: no tique dele fica o 2 no ecrã (None) e o buffer não é gasto."""
        self.feed([1, 2, 4, 5, 6, 7])
        shown = self.ticks(7)
        self.assertEqual(shown, [frame(1), frame(2), None, frame(4), frame(5), frame(6), frame(7)])
        self.assertEqual((self.player.lost, self.player.frozen, self.player.shown), (1, 1, 6))
        self.assertEqual(self.player.interruptions, [])

    def test_empty_buffer_is_an_interruption_until_full_again(self):
        self.feed(range(1, 6))
        self.ticks(5)                                       # mostra 1..5, buffer vazio
        self.assertIsNone(self.player.tick(2.0))           # falta o 6: começa a interrupção
        self.assertEqual(self.player.state, BUFFERING)
        self.feed(range(6, 10))
        self.assertIsNone(self.player.tick(2.2))           # só 4 quadros: continua parado
        self.feed([10])
        self.assertEqual(self.player.tick(2.5), frame(6))  # buffer cheio: retoma
        self.assertEqual(len(self.player.interruptions), 1)
        self.assertAlmostEqual(self.player.interruptions[0], 0.5)

    def test_resumes_after_a_gap_from_the_oldest_buffered_frame(self):
        """Depois de uma falha (quadros 6 a 39 perdidos), retoma no 40 sem tentar "mostrar" os perdidos."""
        self.feed(range(1, 6))
        self.ticks(6)
        self.feed(range(40, 45))
        self.assertEqual(self.player.tick(5.0), frame(40))
        self.assertEqual(self.player.lost, 34)

    def test_burst_above_max_skips_to_the_newest_frames(self):
        """Rajada (quadros presos numa fila chegam todos de uma vez): o buffer volta a 5 e o vídeo salta para a frente."""
        self.player = Player(buffer_frames=5, buffer_max=10)
        self.player.start(FLOW, now=0.0)
        self.feed(range(1, 6))
        self.assertEqual(self.ticks(2), [frame(1), frame(2)])
        self.feed(range(6, 30))                             # 3..29 no buffer: passa de 10
        self.assertEqual(self.ticks(3, start=2.0), [frame(25), frame(26), frame(27)])
        q = self.player.qoe(3.0)
        self.assertEqual((q["skipped"], q["lost"], q["frozen"], q["interruptions"]), (22, 0, 0, 0))

    def test_buffer_up_to_max_is_kept(self):
        self.player = Player(buffer_frames=5, buffer_max=10)
        self.player.start(FLOW, now=0.0)
        self.feed(range(1, 11))
        self.assertEqual((len(self.player._buffer), self.player.skipped), (10, 0))

    def test_buffer_window_sees_burst_and_empty_buffer_between_readings(self):
        """O visualizador lê de segundo a segundo: o pico antes do corte e o buffer vazio não se podem perder."""
        self.player = Player(buffer_frames=5, buffer_max=10)
        self.player.start(FLOW, now=0.0)
        self.feed(range(1, 6))
        self.ticks(6)                                       # mostra 1..5 e esvazia: interrupção
        self.feed(range(6, 30))                             # rajada de 24
        self.ticks(1, start=3.0)                            # cortada para 5 e mostra o 1.º
        self.assertEqual(self.player.buffer_window(), (0, 24))
        self.assertEqual(self.player.buffer_window(), (4, 4))   # nova janela começa no valor atual

    def test_late_and_duplicate_packets_are_dropped(self):
        self.feed([1, 2, 4])
        self.player.receive(pkt(3))                         # fora de ordem: chegou depois do 4
        self.player.receive(pkt(4))                         # duplicado
        self.assertEqual((self.player.received, self.player.late, self.player.lost), (3, 2, 1))

    def test_jitter_zero_with_regular_arrivals(self):
        self.feed(range(1, 20))
        self.assertAlmostEqual(self.player.jitter_ms, 0.0)

    def test_jitter_follows_rfc3550(self):
        """O 2.º pacote chega 16 ms mais tarde do que devia: D = 16 ms e J = 16/16 = 1 ms."""
        self.player.receive(pkt(1, arrival=1.000, timestamp_ms=1000))
        self.player.receive(pkt(2, arrival=1.066, timestamp_ms=1050))
        self.assertAlmostEqual(self.player.jitter_ms, 1.0)

    def test_jitter_ignores_clock_offset(self):
        """Relógio do servidor 1 hora adiantado: como só se usam diferenças, o jitter continua 0."""
        for seq in range(1, 10):
            self.player.receive(pkt(seq, timestamp_ms=3_600_000 + seq * 50))
        self.assertAlmostEqual(self.player.jitter_ms, 0.0)

    def test_start_resets_the_session(self):
        self.feed(range(1, 8))
        self.ticks(5)
        self.player.start("O1/filmeB", now=10.0)
        self.assertEqual((self.player.flow, self.player.state), ("O1/filmeB", BUFFERING))
        self.assertEqual((self.player.received, self.player.shown, self.player.first_frame_delay), (0, 0, None))
        self.assertIsNone(self.player.tick(10.05))          # o buffer da stream antiga foi deitado fora

    def test_qoe(self):
        self.feed([1, 2, 3, 5, 6, 7])                      # 1 perdido em 7: 14,3 %
        self.ticks(7)
        self.player.tick(1.35)                              # buffer vazio: interrupção em curso
        q = self.player.qoe(now=1.85)
        self.assertEqual((q["received"], q["lost"], q["interruptions"]), (6, 1, 1))
        self.assertAlmostEqual(q["loss_pct"], 100 / 7)
        self.assertAlmostEqual(q["interrupted_ms"], 500)    # a interrupção em curso conta até agora
        self.assertAlmostEqual(q["first_frame_ms"], 1000)
        self.assertIn("perda 14.3%", qoe_text(self.player, 1.85))

    def test_server_restart_is_not_taken_as_late_packets(self):
        """O servidor reinicia e volta ao seq 1: o leitor recomeça a partir daí em vez de descartar tudo."""
        self.feed(range(500, 506))
        self.ticks(5)                                       # a reproduzir, com o 505 no buffer
        for seq in range(1, 6):
            self.player.receive(pkt(seq, arrival=3.0))
        self.assertEqual((self.player.state, self.player.late), (BUFFERING, 0))
        self.assertEqual(self.player.tick(3.25), frame(1))  # o quadro antigo (505) foi deitado fora
        self.assertEqual(len(self.player.interruptions), 1)
        self.assertAlmostEqual(self.player.interruptions[0], 0.25)

    def test_small_step_back_is_still_a_late_packet(self):
        self.feed([150])
        self.player.receive(pkt(150 - config.SEQ_RESTART_GAP))                 # exatamente SEQ_RESTART_GAP atrás: atrasado
        self.assertEqual((self.player.late, self.player.received), (1, 1))

    def test_qoe_text_without_stream(self):
        self.assertEqual(qoe_text(Player(), 0.0), "QoE: nenhuma stream escolhida")


class FakeRouting:
    """Regista os pedidos ao plano de controlo em vez de enviar ACTIVATE/DEACTIVATE."""
    def __init__(self):
        self.calls = []

    def activate_local(self, flow):
        self.calls.append(("ativar", flow))
        return f"{flow} pedido"

    def deactivate_local(self, flow):
        self.calls.append(("desativar", flow))
        return f"{flow} largado"


class FakeDataPlane:
    def __init__(self):
        self.local_queue = queue.Queue()


def quiet_logger():
    log = logging.getLogger("ott.test.client")
    log.addHandler(logging.NullHandler())
    log.propagate = False
    return log


class ClientServiceTest(unittest.TestCase):
    def setUp(self):
        self.state = NodeState("O7")
        for flow in ("O1/filmeA", "O1/filmeB"):
            self.state.routing.routes[flow] = {"upstream": "O6", "destinations": {}}
        self.routing = FakeRouting()
        self.data = FakeDataPlane()
        self.client = ClientService(self.state, self.routing, self.data, quiet_logger())

    def test_lists_flows_known_from_announces(self):
        self.assertEqual(self.client.streams_text(), "streams disponíveis: O1/filmeA, O1/filmeB")
        self.client.watch("O1/filmeB")
        self.assertIn("O1/filmeB (a ver)", self.client.streams_text())

    def test_watch_asks_the_control_plane(self):
        self.client.watch(FLOW)
        self.assertEqual(self.routing.calls, [("ativar", FLOW)])
        self.assertEqual((self.client.player.flow, self.client.player.state), (FLOW, BUFFERING))

    def test_switch_releases_the_old_stream_first(self):
        self.client.watch(FLOW)
        self.client.watch("O1/filmeB")
        self.assertEqual(self.routing.calls, [("ativar", FLOW), ("desativar", FLOW), ("ativar", "O1/filmeB")])

    def test_watch_same_stream_again_does_nothing(self):
        self.client.watch(FLOW)
        self.assertEqual(self.client.watch(FLOW), f"já estás a ver {FLOW}")
        self.assertEqual(len(self.routing.calls), 1)

    def test_invalid_flow_name(self):
        self.assertIn("fluxo inválido", self.client.watch("filmeA"))
        self.assertEqual(self.routing.calls, [])

    def test_stop_watching(self):
        self.assertEqual(self.client.stop_watching(), "não estás a ver nenhuma stream")
        self.client.watch(FLOW)
        self.client.stop_watching()
        self.assertEqual(self.routing.calls[-1], ("desativar", FLOW))
        self.assertEqual(self.client.player.state, IDLE)

    def test_snapshot_for_the_viewer(self):
        self.assertIsNone(self.client.snapshot(now=0.0)["flow"])
        self.client.watch(FLOW)
        for seq in range(1, 6):
            self.data.local_queue.put(pkt(seq))
        self.client.poll()
        snap = self.client.snapshot()
        self.assertEqual((snap["flow"], snap["state"], snap["buffer"], snap["buffer_max"]), (FLOW, PLAYING, 4, 5))
        self.assertEqual((snap["target"], snap["limit"]), (config.CLIENT_BUFFER_FRAMES, config.CLIENT_BUFFER_MAX))

    def test_poll_feeds_the_player_from_the_data_plane_queue(self):
        self.client.watch(FLOW)
        for seq in range(1, 6):
            self.data.local_queue.put(pkt(seq))
        self.assertEqual(self.client.poll(), frame(1))
        self.assertTrue(self.data.local_queue.empty())


if __name__ == "__main__":
    unittest.main()
