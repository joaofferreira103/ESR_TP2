"""Testes do servidor de vídeo (Fase 5): leitura do MJPEG do livro, um quadro por pacote, recomeço no fim."""

import logging
import os
import tempfile
import unittest

from ott import config
from ott.forwarding import DataPlane
from ott.protocol.data import MAX_PAYLOAD, unpack_data
from ott.server import StreamServer, VideoError, load_mjpeg
from ott.state import Neighbor, NodeState

FLOW = "O1/filmeA"
BOOK_VIDEO = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "videos", "movie.Mjpeg")
FRAMES = [b"\xff\xd8quadro1\xff\xd9", b"\xff\xd8q2\xff\xd9", b"\xff\xd8quadro tres\xff\xd9"]


def logger():
    log = logging.getLogger("ott.test.server")
    log.addHandler(logging.NullHandler())
    log.propagate = False
    return log


def mjpeg(frames):
    """Bytes de um ficheiro no formato do livro: tamanho em 5 dígitos + JPEG, para cada quadro."""
    return b"".join(f"{len(f):05d}".encode("ascii") + f for f in frames)


class TempFileTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)

    def write(self, data, name="video.Mjpeg"):
        path = os.path.join(self.dir.name, name)
        with open(path, "wb") as f:
            f.write(data)
        return path


class LoadMjpegTest(TempFileTest):
    def test_reads_all_frames(self):
        self.assertEqual(load_mjpeg(self.write(mjpeg(FRAMES))), FRAMES)

    def test_missing_file(self):
        with self.assertRaises(VideoError):
            load_mjpeg(os.path.join(self.dir.name, "nao_existe.Mjpeg"))

    def test_empty_file(self):
        with self.assertRaises(VideoError):
            load_mjpeg(self.write(b""))

    def test_truncated_frame(self):
        with self.assertRaises(VideoError):
            load_mjpeg(self.write(mjpeg(FRAMES)[:-3]))

    def test_not_book_format(self):
        """Um MJPEG "normal" (JPEG seguidos, sem os 5 dígitos) não é aceite."""
        with self.assertRaises(VideoError):
            load_mjpeg(self.write(b"".join(FRAMES)))

    def test_frame_too_big_for_a_packet(self):
        big = b"x" * (MAX_PAYLOAD + 1)
        with self.assertRaises(VideoError):
            load_mjpeg(self.write(mjpeg([big])))

    @unittest.skipUnless(os.path.exists(BOOK_VIDEO), "videos/movie.Mjpeg não está presente")
    def test_book_video(self):
        """O vídeo do livro: 500 quadros, todos JPEG (começam em FF D8 e acabam em FF D9)."""
        frames = load_mjpeg(BOOK_VIDEO)
        self.assertEqual(len(frames), 500)
        self.assertTrue(all(f.startswith(b"\xff\xd8") and f.endswith(b"\xff\xd9") for f in frames))


class StreamServerTest(TempFileTest):
    def setUp(self):
        super().setUp()
        state = NodeState("O1")
        neighbor = Neighbor("O3", "10.0.0.3")
        neighbor.status = "up"
        state.neighbors["O3"] = neighbor
        state.routing.routes[FLOW] = {"server": "O1", "stream": "filmeA", "upstream": None, "cost": 0.0,
                                      "hops": 0, "destinations": {}, "state": "inactive"}
        self.state = state
        self.plane = DataPlane(state, logger())
        self.sent = []
        self.plane._send_bytes = lambda packet, ip: self.sent.append(unpack_data(packet))
        self.server = StreamServer(state, self.plane, logger(), {"filmeA": self.write(mjpeg(FRAMES))})

    def activate(self):
        self.state.routing.routes[FLOW]["destinations"]["O3"] = None

    def test_one_frame_per_packet(self):
        self.activate()
        self.server.tick()
        self.assertEqual([(p.seq, p.payload) for p in self.sent], [(1, FRAMES[0])])

    def test_loops_and_seq_keeps_growing(self):
        """No fim do vídeo recomeça do 1.º quadro, mas o seq continua a subir (V4)."""
        self.activate()
        for _ in range(len(FRAMES) + 2):
            self.server.tick()
        self.assertEqual([p.seq for p in self.sent], [1, 2, 3, 4, 5])
        self.assertEqual([p.payload for p in self.sent], FRAMES + FRAMES[:2])

    def test_video_pauses_without_destinations(self):
        """Sem clientes não sai nada, e o vídeo continua do quadro seguinte quando voltam."""
        self.activate()
        self.server.tick()
        self.state.routing.routes[FLOW]["destinations"].clear()
        self.server.tick()
        self.server.tick()
        self.activate()
        self.server.tick()
        self.assertEqual([(p.seq, p.payload) for p in self.sent], [(1, FRAMES[0]), (2, FRAMES[1])])

    def test_bad_file_fails_at_construction(self):
        with self.assertRaises(VideoError):
            StreamServer(self.state, self.plane, logger(), {"filmeA": self.write(b"lixo")})


if __name__ == "__main__":
    unittest.main()
