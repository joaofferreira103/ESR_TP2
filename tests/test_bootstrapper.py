"""Testes do bootstrapper: validação da topologia e resposta a REGISTER (UDP)."""

import json
import logging
import os
import socket
import tempfile
import threading
import time
import unittest

from ott.bootstrapper import Bootstrapper, TopologyError, load_topology
from ott.protocol import control
from ott.transport import udp
from ott.transport.base import TransportError

CONFIGS = os.path.join(os.path.dirname(__file__), "..", "configs")

# Os avisos esperados nos testes não devem aparecer no terminal (assertLogs continua a apanhá-los)
logging.getLogger("ott.test.bootstrapper").addHandler(logging.NullHandler())

TOPOLOGY = {
    "nodes": {
        "O1": {"ip": "127.0.0.11", "neighbors": ["O2"]},
        "O2": {"ip": "127.0.0.12", "neighbors": ["O1", "O3"]},
        "O3": {"ip": "127.0.0.13", "neighbors": ["O2"]},
    }
}


def write_topology(data):
    """Escreve a topologia num ficheiro temporário e devolve o caminho."""
    f = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8")
    json.dump(data, f)
    f.close()
    return f.name


class LoadTopologyTest(unittest.TestCase):
    def setUp(self):
        self.logger = logging.getLogger("ott.test.bootstrapper")
        self.paths = []

    def tearDown(self):
        for path in self.paths:
            os.remove(path)

    def load(self, data):
        path = write_topology(data)
        self.paths.append(path)
        return load_topology(path, self.logger)

    def test_valid(self):
        nodes = self.load(TOPOLOGY)
        self.assertEqual(nodes["O2"]["neighbors"], ["O1", "O3"])

    def test_unknown_neighbor(self):
        with self.assertRaises(TopologyError):
            self.load({"nodes": {"O1": {"ip": "127.0.0.11", "neighbors": ["O9"]}}})

    def test_invalid_ip(self):
        with self.assertRaises(TopologyError):
            self.load({"nodes": {"O1": {"ip": "<IP_O1>", "neighbors": []}}})

    def test_self_neighbor(self):
        with self.assertRaises(TopologyError):
            self.load({"nodes": {"O1": {"ip": "127.0.0.11", "neighbors": ["O1"]}}})

    def test_asymmetric_warns(self):
        data = {"nodes": {
            "O1": {"ip": "127.0.0.11", "neighbors": ["O2"]},
            "O2": {"ip": "127.0.0.12", "neighbors": []},
        }}
        with self.assertLogs(self.logger, level="WARNING") as logs:
            self.load(data)
        self.assertIn("não simétrica", logs.output[0])

    def test_local_configs_are_valid(self):
        for name in ("local_cenario1.json", "local_cenario2.json"):
            load_topology(os.path.join(CONFIGS, name), self.logger)


class BootstrapperServerTest(unittest.TestCase):
    """O bootstrapper fala UDP (pedido/resposta) e indica aos nós o transporte de controlo."""

    def start(self, **kwargs):
        self.logger = logging.getLogger("ott.test.bootstrapper")
        self.bootstrapper = Bootstrapper(TOPOLOGY["nodes"], self.logger, bind="127.0.0.1", port=0, **kwargs)
        thread = threading.Thread(target=self.bootstrapper.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(self.bootstrapper.stop)

    def setUp(self):
        self.start()

    def request(self, msg):
        return udp.request("127.0.0.1", self.bootstrapper.port, msg, 5, "127.0.0.1")

    def test_known_node(self):
        reply = self.request(control.make_msg(control.REGISTER, "O2"))
        control.validate(reply)
        self.assertEqual(reply["type"], control.NEIGHBORS)
        self.assertEqual(reply["neighbors"], [{"id": "O1", "ip": "127.0.0.11"},
                                              {"id": "O3", "ip": "127.0.0.13"}])
        self.assertEqual(reply["transport"], "udp")

    def test_unknown_node(self):
        reply = self.request(control.make_msg(control.REGISTER, "O99"))
        self.assertEqual(reply["type"], control.ERROR)
        self.assertEqual(reply["reason"], "unknown node")

    def test_wrong_message_type(self):
        reply = self.request(control.make_msg(control.HELLO, "O1"))
        self.assertEqual(reply["type"], control.ERROR)

    def test_repeated_register_gets_same_reply(self):
        """Sem estado: um REGISTER repetido (resposta perdida) recebe a mesma resposta."""
        msg = control.make_msg(control.REGISTER, "O1")
        self.assertEqual(self.request(msg), self.request(msg))

    def test_tcp_transport_is_announced(self):
        self.bootstrapper.stop()
        self.start(transport="tcp")
        reply = self.request(control.make_msg(control.REGISTER, "O1"))
        self.assertEqual(reply["transport"], "tcp")

    def test_unknown_transport_is_refused(self):
        with self.assertRaises(ValueError):
            Bootstrapper(TOPOLOGY["nodes"], self.logger, bind="127.0.0.1", port=0, transport="sctp")

    def test_invalid_datagram_is_ignored(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.sendto(b"isto nao e json", ("127.0.0.1", self.bootstrapper.port))
        with self.assertLogs(self.logger, level="INFO"):
            reply = self.request(control.make_msg(control.REGISTER, "O1"))
        self.assertEqual(reply["type"], control.NEIGHBORS)


class RequestTest(unittest.TestCase):
    def test_nobody_listening_fails_fast(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        start = time.monotonic()
        with self.assertRaises(TransportError):
            udp.request("127.0.0.1", port, control.make_msg(control.REGISTER, "O1"), 5, "127.0.0.1")
        self.assertLess(time.monotonic() - start, 1.0)   # ICMP: não espera os 5 s

    def test_lost_request_is_repeated(self):
        """O primeiro REGISTER perde-se (o servidor ignora-o): a repetição recebe resposta."""
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server:
            server.bind(("127.0.0.1", 0))
            port = server.getsockname()[1]

            def serve():
                server.settimeout(5)
                server.recvfrom(2048)                       # perdido
                data, addr = server.recvfrom(2048)          # repetição
                server.sendto(control.encode_udp(control.make_msg(control.NEIGHBORS, "b", neighbors=[])), addr)

            t = threading.Thread(target=serve, daemon=True)
            t.start()
            reply = udp.request("127.0.0.1", port, control.make_msg(control.REGISTER, "O1"), 5, "127.0.0.1")
            t.join(5)
        self.assertEqual(reply["type"], control.NEIGHBORS)


if __name__ == "__main__":
    unittest.main()
