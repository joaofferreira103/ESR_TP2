"""Papel servidor: gera os pacotes de cada fluxo e entrega-os ao plano de dados, só quando o fluxo tem Destinos.

Fase 4: o conteúdo é texto numerado ("O1/filmeA pacote 37"), para testar a árvore e o plano de dados
sem vídeo. Na Fase 5, o texto é substituído pelos quadros do ficheiro MJPEG de cada stream.

Uma thread própria (e não uma tarefa do scheduler): o vídeo precisa de um ritmo regular, e o scheduler é
partilhado com tarefas que podem demorar. A mesma thread trata de todas as streams do servidor.
O seq de cada fluxo só avança quando um pacote sai: se os clientes saírem e voltarem, o seq continua
de onde estava e o cliente não confunde pacotes novos com antigos.
"""

import threading
import time

from ott import config
from ott.routing import flow_name


class StreamServer:
    def __init__(self, state, data_plane, logger, streams, interval=config.DATA_INTERVAL):
        """streams = {nome: ficheiro} (o ficheiro só é usado na Fase 5)."""
        self.state = state
        self.data_plane = data_plane
        self.logger = logger
        self.flows = [flow_name(state.node_id, s) for s in sorted(streams)]
        self.interval = interval
        self._seq = dict.fromkeys(self.flows, 0)
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        self._thread = threading.Thread(target=self._loop, name="servidor", daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join()

    def _loop(self):
        # Ritmo fixo (próximo instante += intervalo) para não acumular desvio
        next_tick = time.monotonic()
        while not self._stop.is_set():
            self.tick()
            next_tick += self.interval
            delay = next_tick - time.monotonic()
            if delay < 0:
                next_tick = time.monotonic()    # atrasou-se mais do que um intervalo: não recupera em rajada
                delay = 0
            self._stop.wait(delay)

    def tick(self):
        """Um pacote novo de cada fluxo com Destinos. O plano de dados não envia nada a um fluxo sem Destinos."""
        for flow in self.flows:
            seq = self._seq[flow] + 1
            payload = f"{flow} pacote {seq}".encode("utf-8")
            if self.data_plane.send_from_server(flow, seq, payload):
                self._seq[flow] = seq
