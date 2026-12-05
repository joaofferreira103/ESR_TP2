"""Papel servidor: lê os vídeos MJPEG das suas streams e envia um quadro de cada fluxo a cada DATA_INTERVAL,
só quando o fluxo tem Destinos.

Formato MJPEG do livro de apoio (movie.Mjpeg): cada quadro é um JPEG precedido do seu tamanho em
5 dígitos ASCII (ex.: "06014" + 6014 bytes). Os quadros são independentes, por isso cada pacote leva um
quadro inteiro e mais nada (V2): o cabeçalho de dados (ott.protocol.data) já tem o seq e o timestamp que
o cabeçalho RTP do livro traria. Um quadro maior do que a MTU é fragmentado pelo IP (V3).

Os ficheiros são lidos por inteiro no arranque (cerca de 4,5 MB cada): um ficheiro em falta ou mal formado
dá erro logo ao arrancar, e não a meio de um teste; e recomeçar o vídeo é só voltar ao índice 0.

O quadro enviado é escolhido pelo seq: quadro = quadros[(seq - 1) % n]. Quando o vídeo acaba recomeça do
início (V4), e o seq continua a subir, para o cliente não confundir o recomeço com pacotes antigos. Como o
seq só avança quando um pacote sai, sem clientes o vídeo fica parado e continua daí quando voltarem.

Uma thread própria (e não uma tarefa do scheduler): o vídeo precisa de um ritmo regular, e o scheduler é
partilhado com tarefas que podem demorar. A mesma thread trata de todas as streams do servidor.
"""

import threading
import time

from ott import config
from ott.protocol.data import MAX_PAYLOAD
from ott.routing import flow_name

# Dígitos ASCII com o tamanho de cada quadro, no formato MJPEG do livro
MJPEG_LENGTH_DIGITS = 5


class VideoError(Exception):
    """Ficheiro de vídeo em falta, vazio ou mal formado."""


def load_mjpeg(path):
    """Lê um ficheiro MJPEG no formato do livro. Devolve a lista de quadros (bytes de cada JPEG).

    Lança VideoError se o ficheiro não abrir, estiver vazio, estiver truncado, ou tiver um quadro
    que não cabe num pacote de dados.
    """
    try:
        with open(path, "rb") as f:
            data = f.read()
    except OSError as e:
        raise VideoError(f"não foi possível ler {path}: {e.strerror}") from e
    frames = []
    pos = 0
    while pos < len(data):
        header = data[pos:pos + MJPEG_LENGTH_DIGITS]
        if len(header) < MJPEG_LENGTH_DIGITS or not header.isdigit():
            raise VideoError(f"{path}: quadro {len(frames) + 1} (byte {pos}) sem o tamanho em "
                             f"{MJPEG_LENGTH_DIGITS} dígitos: não é um ficheiro MJPEG do livro")
        size = int(header)
        pos += MJPEG_LENGTH_DIGITS
        if pos + size > len(data):
            raise VideoError(f"{path}: quadro {len(frames) + 1} truncado ({size} bytes anunciados, "
                             f"{len(data) - pos} disponíveis)")
        if size > MAX_PAYLOAD:
            raise VideoError(f"{path}: quadro {len(frames) + 1} com {size} bytes não cabe num pacote "
                             f"(máximo {MAX_PAYLOAD})")
        frames.append(data[pos:pos + size])
        pos += size
    if not frames:
        raise VideoError(f"{path}: ficheiro vazio")
    return frames


class StreamServer:
    def __init__(self, state, data_plane, logger, streams, interval=config.DATA_INTERVAL):
        """streams = {nome: ficheiro MJPEG}. Lança VideoError se algum ficheiro não servir."""
        self.state = state
        self.data_plane = data_plane
        self.logger = logger
        self.interval = interval
        self._frames = {}               # fluxo -> [quadros JPEG]
        for stream, path in sorted(streams.items()):
            flow = flow_name(state.node_id, stream)
            frames = load_mjpeg(path)
            self._frames[flow] = frames
            average = sum(len(f) for f in frames) // len(frames)
            logger.info(f"stream {flow}: {path}, {len(frames)} quadros ({len(frames) * interval:.0f} s), "
                        f"média {average} bytes por quadro")
        self.flows = list(self._frames)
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
        """Um quadro novo de cada fluxo com Destinos. O plano de dados não envia nada a um fluxo sem Destinos."""
        for flow in self.flows:
            frames = self._frames[flow]
            seq = self._seq[flow] + 1
            index = (seq - 1) % len(frames)
            if self.data_plane.send_from_server(flow, seq, frames[index]):
                self._seq[flow] = seq
                if index == 0 and seq > 1:
                    self.logger.debug(f"{flow}: fim do vídeo, recomeça do início (seq {seq})")
