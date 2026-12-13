"""Testes do transporte de controlo UDP: segmentos, handshake, fiabilidade com perda, duplicados e
troca de ordem simulados, fecho e falhas. Os canais são criados aos pares em 127.0.0.3x."""

import logging
import random
import socket
import threading
import time
import unittest
from unittest import mock

from ott import config
from ott.protocol import control
from ott.transport import udp
from ott.transport.base import TransportError
from tests.test_neighbors import wait_until

WAIT = 10.0
IP_A = "127.0.0.31"     # quem inicia a ligação
IP_B = "127.0.0.32"     # quem escuta

logger = logging.getLogger("ott.test.udp")
logger.propagate = False
logger.addHandler(logging.NullHandler())


def free_udp_port(ip):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind((ip, 0))
        return s.getsockname()[1]


class Network:
    """Rede simulada: substitui UdpChannel._transmit para perder, duplicar e atrasar segmentos."""

    def __init__(self, loss=0.0, dup=0.0, reorder=0.0, seed=1):
        self.loss, self.dup, self.reorder = loss, dup, reorder
        self.rng = random.Random(seed)
        self.lock = threading.Lock()
        self.drop = None        # drop(channel, kind, seq) -> True para perder sempre esse segmento
        self.delay = None       # delay(channel) -> atraso em s de todos os segmentos desse canal (latência)
        self.original = udp.UdpChannel._transmit
        network = self

        def transmit(channel, data):
            kind, _, seq, _, _ = udp.decode_segment(data)
            if network.drop is not None and network.drop(channel, kind, seq):
                return True
            with network.lock:
                lost = network.rng.random() < network.loss
                copies = 2 if network.rng.random() < network.dup else 1
                delayed = network.rng.random() < network.reorder
            if lost:
                return True
            latency = network.delay(channel) if network.delay is not None else 0
            for _ in range(copies):
                if delayed or latency:
                    threading.Timer(latency or 0.03, network.original, args=(channel, data)).start()
                else:
                    network.original(channel, data)
            return True

        self.patch = mock.patch.object(udp.UdpChannel, "_transmit", transmit)

    def __enter__(self):
        self.patch.start()
        return self

    def __exit__(self, *exc):
        self.patch.stop()


class Side:
    """Um lado de um canal: mensagens recebidas e falhas, por ordem."""

    def __init__(self):
        self.events = []
        self.lock = threading.Lock()

    def on_message(self, neighbor_id, msg):
        with self.lock:
            self.events.append(("msg", msg.get("n")))

    def on_closed(self, neighbor_id, reason):
        with self.lock:
            self.events.append(("closed", reason))

    def messages(self):
        with self.lock:
            return [n for kind, n in self.events if kind == "msg"]

    def closes(self):
        with self.lock:
            return [r for kind, r in self.events if kind == "closed"]


class UdpChannelTest(unittest.TestCase):
    def setUp(self):
        self.port = free_udp_port(IP_B)
        self.a, self.b = Side(), Side()
        self.accepted = []
        self.channels = []
        self.listener = None

    def tearDown(self):
        for channel in self.channels:
            channel.close()
        if self.listener is not None:
            self.listener.close()

    def listen(self, start=True):
        def on_channel(channel, hello):
            self.accepted.append(hello["src"])
            self.channels.append(channel)
            try:
                channel.respond(control.make_msg(control.HELLO_ACK, "B"))
                confirm = channel.receive_handshake(WAIT)
            except TransportError:
                return
            self.assertEqual(confirm["type"], control.HELLO_CONFIRM)
            if start:
                channel.start()
            self.b_channel = channel

        transport = udp.UdpTransport(self.b.on_message, self.b.on_closed, logger, IP_B)
        self.listener = transport.listen(self.port, on_channel)
        self.listener.start()

    def connect(self, timeout=WAIT):
        transport = udp.UdpTransport(self.a.on_message, self.a.on_closed, logger, IP_A)
        channel, reply = transport.connect(IP_B, self.port, control.make_msg(control.HELLO, "A"), timeout)
        self.channels.append(channel)
        self.assertEqual((reply["type"], channel.neighbor_id), (control.HELLO_ACK, "B"))
        channel.respond(control.make_msg(control.HELLO_CONFIRM, "A"))
        channel.start()
        self.assertTrue(wait_until(lambda: hasattr(self, "b_channel"), WAIT))
        return channel, self.b_channel

    @staticmethod
    def msg(n):
        return control.make_msg("TESTE", "X", n=n)

    # --- Segmentos ---

    def test_segment_round_trip(self):
        data = udp.encode_segment(udp.DATA, 7, 3, 2, b"{}")
        self.assertEqual(udp.decode_segment(data), (udp.DATA, 7, 3, 2, b"{}"))

    def test_invalid_segments(self):
        for data in (b"abc", bytes([9]) + udp.encode_segment(udp.ACK, 1)[1:],
                     udp.encode_segment(udp.ACK, 1)[:1] + bytes([77]) + udp.encode_segment(udp.ACK, 1)[2:]):
            with self.assertRaises(udp.SegmentError):
                udp.decode_segment(data)

    # --- Entrega ---

    def test_in_order_delivery_both_ways(self):
        self.listen()
        a, b = self.connect()
        for i in range(200):
            self.assertTrue(a.send(self.msg(i)))
            self.assertTrue(b.send(self.msg(i)))
        self.assertTrue(wait_until(lambda: len(self.b.messages()) == 200 and len(self.a.messages()) == 200, WAIT))
        self.assertEqual(self.b.messages(), list(range(200)))
        self.assertEqual(self.a.messages(), list(range(200)))

    def test_reliable_with_loss_duplicates_and_reordering(self):
        """20% de perda, 10% de duplicados e 10% de atrasos, em todos os segmentos (handshake incluído):
        tudo chega, por ordem e uma única vez."""
        with mock.patch.object(config, "UDP_RTO_INITIAL", 0.1), \
                Network(loss=0.2, dup=0.1, reorder=0.1):
            self.listen()
            a, b = self.connect()
            for i in range(300):
                self.assertTrue(a.send(self.msg(i)))
                self.assertTrue(b.send(self.msg(i)))
            self.assertTrue(wait_until(lambda: len(self.b.messages()) >= 300 and len(self.a.messages()) >= 300,
                                       30), (len(self.a.messages()), len(self.b.messages()), self.a.closes(), self.b.closes()))
            time.sleep(0.3)     # repetições atrasadas que ainda estejam a chegar não podem ser entregues
        self.assertEqual(self.b.messages(), list(range(300)))
        self.assertEqual(self.a.messages(), list(range(300)))
        self.assertEqual(self.a.closes() + self.b.closes(), [])

    def test_rto_learns_rtt_larger_than_rto(self):
        """A latência sobe depois do arranque para mais do que o RTO aprendido. Sem guardar o RTO
        duplicado (RFC 6298), todas as mensagens eram retransmitidas, nenhuma dava medição (Karn) e o
        SRTT ficava no valor antigo para sempre. Com ele, as mensagens seguintes já medem o RTT novo."""
        with mock.patch.object(config, "UDP_RTO_MIN", 0.02), Network() as network:
            self.listen()
            a, b = self.connect()
            network.delay = lambda channel: 0.1 if channel is b else 0      # os ACK de b chegam 100 ms depois
            for i in range(15):
                a.send(self.msg(i))
                self.assertTrue(a.flush(WAIT))
            self.assertGreater(a._srtt, 0.04)
            self.assertGreater(a._rto, 0.1)
        self.assertEqual(self.a.closes() + self.b.closes(), [])

    def test_flush_waits_for_ack(self):
        self.listen()
        a, _ = self.connect()
        for i in range(50):
            a.send(self.msg(i))
        self.assertTrue(a.flush(WAIT))
        self.assertEqual(a.pending(), 0)
        # O ACK sai antes da entrega ao handler: esta pode demorar um instante
        self.assertTrue(wait_until(lambda: len(self.b.messages()) == 50))

    def test_messages_before_start_wait_for_it(self):
        """Mensagens que chegam antes de start() são entregues depois, por ordem."""
        self.listen(start=False)
        a, b = self.connect()
        for i in range(5):
            a.send(self.msg(i))
        self.assertTrue(a.flush(WAIT))
        self.assertEqual(self.b.messages(), [])
        b.start()
        self.assertTrue(wait_until(lambda: self.b.messages() == list(range(5))))

    # --- Handshake ---

    def test_repeated_hello_creates_one_channel(self):
        """As primeiras respostas ao HELLO (ACK e HELLO_ACK) perdem-se: o HELLO é repetido para a porta
        de controlo, mas só há um canal do outro lado."""
        lost = []

        def drop(channel, kind, seq):
            if seq == 1 and kind in (udp.ACK, udp.DATA) and channel.neighbor_id == "A" and len(lost) < 4:
                lost.append(seq)
                return True
            return False

        with mock.patch.object(config, "UDP_RTO_INITIAL", 0.1), Network() as network:
            network.drop = drop
            self.listen()
            self.connect()
        self.assertEqual(len(lost), 4)
        self.assertEqual(self.accepted, ["A"])

    def test_connect_to_nobody_times_out(self):
        transport = udp.UdpTransport(self.a.on_message, self.a.on_closed, logger, IP_A)
        start = time.monotonic()
        with self.assertRaises(TransportError):
            transport.connect(IP_B, self.port, control.make_msg(control.HELLO, "A"), 0.5)
        self.assertLess(time.monotonic() - start, 2)

    # --- Fecho e falhas ---

    def test_close_notifies_peer_once(self):
        self.listen()
        a, b = self.connect()
        a.close()
        self.assertTrue(wait_until(lambda: self.b.closes() == ["ligação fechada"]))
        time.sleep(0.3)
        self.assertEqual(self.a.closes(), [])           # close() local não chama on_closed
        self.assertEqual(self.b.closes(), ["ligação fechada"])
        self.assertTrue(b.closed)

    def test_messages_before_close_are_delivered_first(self):
        """O LEAVE enviado antes do fecho é entregue antes do on_closed (motivo "saiu", não "fechada")."""
        self.listen()
        a, _ = self.connect()
        a.send(self.msg("leave"))
        self.assertTrue(a.flush(WAIT))
        a.close()
        self.assertTrue(wait_until(lambda: len(self.b.events) == 2))
        self.assertEqual(self.b.events, [("msg", "leave"), ("closed", "ligação fechada")])

    def test_crash_detected_by_icmp(self):
        self.listen()
        a, b = self.connect()
        b._sock.close()             # sem CLOSE: como um kill -9
        self.assertTrue(wait_until(lambda: len(self.a.closes()) == 1, 2))
        self.assertIn("ICMP", self.a.closes()[0])

    def test_silent_peer_fails_after_retries(self):
        """O vizinho deixa de responder sem fechar o socket (kill -STOP): ao fim de UDP_MAX_RETRIES
        retransmissões sem ACK, o canal falha."""
        with mock.patch.object(config, "UDP_MAX_RETRIES", 2), mock.patch.object(config, "UDP_RTO_MAX", 0.2), \
                Network() as network:
            self.listen()
            a, b = self.connect()
            network.drop = lambda channel, kind, seq: channel is b
            a.send(self.msg(1))
            self.assertTrue(wait_until(lambda: len(self.a.closes()) == 1, 5))
        self.assertIn("retransmissões", self.a.closes()[0])

    def test_full_queue_does_not_block(self):
        with mock.patch.object(config, "SEND_QUEUE_MAX", 10), Network() as network:
            self.listen()
            a, b = self.connect()
            network.drop = lambda channel, kind, seq: channel is b      # sem ACK: nada sai da fila
            for i in range(10):
                self.assertTrue(a.send(self.msg(i)))
            start = time.monotonic()
            self.assertFalse(a.send(self.msg("a mais")))
            self.assertLess(time.monotonic() - start, 0.1)

    def test_oversized_message_is_refused(self):
        self.listen()
        a, _ = self.connect()
        self.assertFalse(a.send(control.make_msg("TESTE", "X", pad="x" * config.UDP_MAX_PAYLOAD)))
        self.assertFalse(a.closed)


if __name__ == "__main__":
    unittest.main()
