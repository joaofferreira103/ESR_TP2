"""Testes do estado em JSON (ott.snapshot) e da leitura do visualizador (ott.viewer), sem rede."""

import json
import os
import tempfile
import time
import unittest

from ott.metrics import LinkMetrics
from ott.snapshot import build_snapshot, write_snapshot
from ott.state import Neighbor, NodeState
from ott.viewer import PAGE, Viewer, collect, load_layout

EPOCH = 1_000_000


def make_state():
    """O3 com vizinhos O2 (up, estático) e O5 (up, dinâmico), rota ativa de O1/filmeA pelo O2."""
    state = NodeState("O3")
    for neighbor_id, dynamic in (("O2", False), ("O5", True)):
        n = Neighbor(neighbor_id, "10.0.0.1", static=not dynamic, dynamic=dynamic)
        n.status = "up"
        state.neighbors[neighbor_id] = n
    m = LinkMetrics(now=0.0)
    for seq in range(1, 8):
        m.on_probe_sent(seq, seq * 0.2)
        m.on_reply(seq, seq * 0.2 + 0.004)
    state.link_metrics["O2"] = m
    streams = {"filmeA": {"cost": 2.0, "hops": 1, "active": False, "via": "O1"}}
    state.routing.on_announce("O2", "O1", (EPOCH, 1), streams, 3.0, 100.0)
    state.routing.on_activate("O5", "O1/filmeA", 100.0)
    return state


class SnapshotTest(unittest.TestCase):
    def test_contents(self):
        data = build_snapshot(make_state(), now=2.0)
        self.assertEqual(data["id"], "O3")
        self.assertFalse(data["stopped"])
        self.assertEqual([(n["id"], n["dynamic"]) for n in data["neighbors"]], [("O2", False), ("O5", True)])
        link = data["links"]["O2"]
        self.assertEqual(link["srtt_ms"], 4.0)
        self.assertGreater(link["cost_ms"], 0)
        route = data["routes"]["O1/filmeA"]
        self.assertEqual((route["upstream"], route["state"], route["destinations"]), ("O2", "active", ["O5"]))
        json.dumps(data)        # serializável

    def test_write_is_complete_and_replaces(self):
        with tempfile.TemporaryDirectory() as d:
            data = build_snapshot(make_state(), now=2.0)
            path = write_snapshot(data, d)
            write_snapshot(dict(data, stopped=True), d)
            self.assertEqual(os.listdir(d), ["O3.json"])          # sem ficheiros temporários
            with open(path, encoding="utf-8") as f:
                self.assertTrue(json.load(f)["stopped"])


class ViewerTest(unittest.TestCase):
    def test_collect_ignores_broken_files_and_computes_age(self):
        with tempfile.TemporaryDirectory() as d:
            write_snapshot(build_snapshot(make_state(), now=2.0), d)
            with open(os.path.join(d, "O9.json"), "w") as f:
                f.write('{"id": "O9", "ti')                          # ficheiro a meio
            states = collect(d, now=time.time() + 5)
            self.assertEqual(list(states), ["O3"])
            self.assertAlmostEqual(states["O3"]["age"], 5, delta=0.5)

    def test_layout_from_core_topology(self):
        positions, edges, ids = load_layout("configs/core_arvores.json", "topologias/topologia_ott.xml")
        self.assertEqual(len(ids), 10)
        self.assertEqual(set(positions), set(ids))               # todos os core_node existem no XML
        self.assertIn(["O1", "O2"], edges)
        self.assertNotIn(["O2", "O1"], edges)                    # cada aresta uma vez

    def test_layout_without_topology(self):
        positions, edges, ids = load_layout("configs/core_arvores.json", None)
        self.assertEqual(positions, {})
        self.assertEqual(len(ids), 10)

    def test_snapshot_without_client_has_no_client_section(self):
        self.assertIsNone(build_snapshot(make_state(), now=2.0)["client"])

    def test_snapshot_with_client(self):
        class FakeClient:
            def snapshot(self):
                return {"flow": "O1/filmeA", "buffer": 5}
        self.assertEqual(build_snapshot(make_state(), now=2.0, client=FakeClient())["client"]["buffer"], 5)

    def test_buffer_history_keeps_new_states_of_the_last_minute(self):
        with tempfile.TemporaryDirectory() as d:
            viewer = Viewer("configs/core_streaming.json", "topologias/topologia_ott.xml", d)
            client = {"flow": "O1/filmeA", "state": "a reproduzir", "buffer": 5, "buffer_min": 4, "buffer_max": 6}
            for t, buffer in ((1000.0, 5), (1000.0, 5), (1001.0, 3), (1100.0, 2)):
                with open(os.path.join(d, "O9.json"), "w") as f:
                    json.dump({"id": "O9", "time": t, "client": dict(client, buffer=buffer)}, f)
                state = viewer.state(now=t)
            # O estado repetido (mesmo instante) não entra; os de há mais de VIEWER_HISTORY saem
            self.assertEqual([p[:2] for p in state["history"]["O9"]], [[1100.0, 2]])
            json.dumps(state)

    def test_state_and_page(self):
        with tempfile.TemporaryDirectory() as d:
            viewer = Viewer("configs/core_arvores.json", "topologias/topologia_ott.xml", d)
            state = viewer.state()
            self.assertEqual(state["nodes"], {})
            json.dumps(state)
        self.assertIn("estado.json", PAGE)


if __name__ == "__main__":
    unittest.main()
