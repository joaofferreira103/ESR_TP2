"""Testes da janela do cliente (Fase 5). Só correm com ecrã (DISPLAY); sem ele são ignorados."""

import logging
import os
import threading
import unittest

from ott.client import WindowError
from ott.state import NodeState

try:
    import tkinter
    tkinter.Tk().destroy()
    HAS_DISPLAY = True
except Exception:       # sem Tkinter ou sem ecrã
    HAS_DISPLAY = False

VIDEO = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "videos", "filmeA.Mjpeg")


class FakePlayer:
    flow = None


class FakeClient:
    """Faz de ClientService: poll() devolve os quadros dados, um por tique."""
    def __init__(self, frames):
        self.frames = list(frames)
        self.player = FakePlayer()
        self.watched = []

    def poll(self):
        return self.frames.pop(0) if self.frames else None

    def watch(self, flow):
        self.watched.append(flow)
        self.player.flow = flow
        return f"a ver {flow}"

    def stop_watching(self):
        self.player.flow = None
        return "largado"

    def qoe_text(self):
        return "QoE"


def quiet_logger():
    log = logging.getLogger("ott.test.client_window")
    log.addHandler(logging.NullHandler())
    log.propagate = False
    return log


@unittest.skipUnless(HAS_DISPLAY, "sem ecrã")
@unittest.skipUnless(os.path.exists(VIDEO), "videos/filmeA.Mjpeg não está presente")
class VideoWindowTest(unittest.TestCase):
    def setUp(self):
        from ott.client_window import VideoWindow
        from ott.server import load_mjpeg
        self.frames = load_mjpeg(VIDEO)[:3]
        self.state = NodeState("O7")
        self.state.routing.routes["O1/filmeA"] = {"upstream": "O6", "destinations": {}}
        self.client = FakeClient([self.frames[0], None, b"isto nao e um jpeg", self.frames[1]])
        self.stop = threading.Event()
        self.window = VideoWindow("O7", self.state, self.client, self.stop, quiet_logger())
        self.addCleanup(self.window.root.destroy)
        self.window._next_tick = 0.0

    def test_shows_the_jpeg_frames(self):
        self.window._tick()
        self.assertEqual((self.window._photo.width(), self.window._photo.height()), (384, 288))
        first = self.window._photo
        self.window._tick()                                 # None: fica o mesmo quadro
        self.assertIs(self.window._photo, first)
        self.window._tick()                                 # JPEG inválido: ignorado, fica o mesmo
        self.assertIs(self.window._photo, first)
        self.window._tick()
        self.assertIsNot(self.window._photo, first)

    def test_stream_list_and_watch_button(self):
        self.window._refresh()
        self.assertEqual(self.window.listbox.get(0, tkinter.END), ("O1/filmeA",))
        self.window._watch()                                # sem nada escolhido: não pede nada
        self.assertEqual(self.client.watched, [])
        self.window.listbox.selection_set(0)
        self.window._watch()
        self.assertEqual(self.client.watched, ["O1/filmeA"])

    def test_stop_request_ends_the_loop(self):
        self.stop.set()
        self.window._tick()
        self.assertEqual(self.client.frames[0], self.frames[0])   # já não pediu quadros


class NoDisplayTest(unittest.TestCase):
    def test_window_error_without_display(self):
        """Sem DISPLAY, criar a janela dá WindowError (o nó mostra a mensagem e termina)."""
        try:
            from ott.client_window import VideoWindow
        except ImportError:
            self.skipTest("sem Tkinter ou Pillow")
        saved = {k: os.environ.pop(k) for k in ("DISPLAY", "WAYLAND_DISPLAY") if k in os.environ}
        self.addCleanup(os.environ.update, saved)
        with self.assertRaises(WindowError):
            VideoWindow("O7", NodeState("O7"), FakeClient([]), threading.Event(), quiet_logger())


if __name__ == "__main__":
    unittest.main()
