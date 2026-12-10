"""Papel cliente: recebe quadros do plano de dados, mantém o buffer de reprodução, mostra o vídeo e recolhe métricas QoE.

Duas camadas, como a RoutingTable / RoutingService:
- Player: a lógica do leitor, sem rede, sem threads e sem janela (testável);
- ClientService: liga o Player ao nó. Escolhe a stream (comandos "ver" / "parar", que pedem e largam o
  fluxo ao plano de controlo), tira os pacotes da fila do plano de dados e chama o tique a cada
  DATA_INTERVAL. No modo sem janela (--no-gui) é uma thread própria que deita fora os quadros (só
  interessam as métricas); no modo com janela é a janela Tkinter que chama poll() (Fase 5, passo 5).

Quem usa o Player só tem de:
- start(fluxo, agora) quando o utilizador escolhe uma stream, e stop() quando a larga;
- receive(pacote) para cada pacote que o plano de dados entrega ao cliente local;
- tick(agora) a cada DATA_INTERVAL (50 ms): devolve o quadro JPEG a mostrar, ou None (fica o anterior).

Buffer de reprodução (V7): o leitor só começa a mostrar quando tem CLIENT_BUFFER_FRAMES quadros (~250 ms).
Se o buffer esvaziar (deixam de chegar quadros), a imagem fica parada até voltar a ter CLIENT_BUFFER_FRAMES
quadros: é uma interrupção, e a sua duração é medida.

Limite do buffer (Fase 6): quando os quadros chegam em rajada (por exemplo, os que estavam presos na fila
de um link lento), o buffer pode crescer muito, e o vídeo fica atrasado esse tempo todo, para sempre. Se
passar de CLIENT_BUFFER_MAX quadros, deitam-se fora os mais antigos até voltar a CLIENT_BUFFER_FRAMES:
o vídeo salta para a frente e volta ao atraso de ~250 ms. É a mesma regra dos pacotes atrasados: em tempo
real não vale a pena mostrar um quadro antigo. Os descartados contam à parte ("saltados"), não como perda.

Reprodução ao ritmo do seq: em cada tique mostra-se o quadro com o seq seguinte. Se esse quadro se perdeu
(o primeiro do buffer já é posterior), o anterior fica mais um tique no ecrã e o buffer não é gasto.
Assim uma perda isolada é só um "congelamento" de 50 ms e não vai esvaziando o buffer.

Pacotes atrasados, fora de ordem ou duplicados (seq <= maior seq já recebido) são descartados, a mesma
regra do plano de dados: em tempo real não vale a pena mostrar um quadro antigo. Exceção: um seq mais de
SEQ_RESTART_GAP abaixo do maior é um servidor reiniciado (voltou ao seq 1), e o leitor recomeça a partir dele.

Métricas QoE (V8), por sessão (recomeçam a cada start):
- perda: buracos no seq dos pacotes recebidos, perdidos / (recebidos + perdidos);
- jitter: o do RFC 3550 (RTP). Para cada pacote, D = (diferença entre chegadas no cliente) - (diferença
  entre os timestamps do servidor), e J += (|D| - J) * QOE_JITTER_GAIN. Só usa diferenças, por isso os
  relógios do servidor e do cliente não precisam de estar acertados;
- tempo até ao primeiro quadro: do start (pedido do utilizador) até ao primeiro quadro mostrado;
- interrupções: de cada vez que o buffer esvazia, do tique em que faltou o quadro até ao tique em que a
  reprodução retoma.
"""

import collections
import queue
import threading
import time

from ott import config
from ott.protocol.data import seq_restarted
from ott.routing import FLOW_SEPARATOR
from ott.scheduler import run_at_fixed_rate

# Estados do leitor
IDLE = "parado"
BUFFERING = "a encher o buffer"
PLAYING = "a reproduzir"


class Player:
    def __init__(self, buffer_frames=config.CLIENT_BUFFER_FRAMES, buffer_max=config.CLIENT_BUFFER_MAX):
        self.buffer_frames = buffer_frames
        self.buffer_max = buffer_max
        # receive/tick correm na thread do leitor; start/stop/qoe vêm também da thread do terminal
        self._lock = threading.Lock()
        self._reset(None, None)

    def _reset(self, flow, now):
        self.flow = flow
        self.state = IDLE if flow is None else BUFFERING
        self._buffer = collections.deque()  # (seq, quadro), por ordem crescente de seq
        self._next_seq = None               # seq a mostrar no próximo tique (definido ao começar a reproduzir)
        self._highest = None                # maior seq recebido (para os buracos e os atrasados)
        self._previous = None               # (chegada, timestamp_ms) do pacote anterior, para o jitter
        self._requested_at = now
        self._interrupted_at = None         # início da interrupção em curso
        self.first_frame_delay = None       # s, do pedido ao primeiro quadro mostrado
        self.received = 0                   # pacotes aceites no buffer
        self.lost = 0                       # buracos no seq
        self.late = 0                       # atrasados, fora de ordem ou duplicados (descartados)
        self.skipped = 0                    # descartados por o buffer passar de buffer_max (rajadas)
        self.shown = 0                      # quadros mostrados
        self.frozen = 0                     # tiques em que o quadro do seq se perdeu e ficou o anterior
        self.jitter_ms = 0.0
        self.interruptions = []             # durações (s) das interrupções já terminadas
        # Mínimo e máximo do buffer desde a última leitura (buffer_window), para o visualizador: o buffer
        # muda a cada 50 ms e o estado só é escrito de segundo a segundo
        self._window_min = 0
        self._window_max = 0

    # --- Comandos do utilizador ---

    def start(self, flow, now):
        """Começa uma sessão nova com o fluxo indicado (também serve para trocar de stream)."""
        with self._lock:
            self._reset(flow, now)

    def stop(self):
        with self._lock:
            self._reset(None, None)

    # --- Pacotes e tiques ---

    def receive(self, packet):
        """Um pacote entregue pelo plano de dados (forwarding.LocalPacket). Pacotes de outros fluxos são ignorados."""
        with self._lock:
            if packet.flow != self.flow or self.state == IDLE:
                return
            if seq_restarted(self._highest, packet.seq):
                self._restart(packet.arrival)
            if self._highest is not None and packet.seq <= self._highest:
                self.late += 1
                return
            if self._highest is not None:
                self.lost += packet.seq - self._highest - 1
            self._highest = packet.seq
            self._update_jitter(packet.arrival, packet.timestamp_ms)
            self.received += 1
            self._buffer.append((packet.seq, packet.payload))
            self._window_max = max(self._window_max, len(self._buffer))

    def _trim(self):
        """Buffer acima de buffer_max: larga os quadros mais antigos até ficar com buffer_frames, e a
        reprodução continua a partir do mais antigo que fica (sem "congelar" nos seq saltados)."""
        while len(self._buffer) > self.buffer_frames:
            self._buffer.popleft()
            self.skipped += 1
        if self.state == PLAYING:
            self._next_seq = self._buffer[0][0]

    def _restart(self, now):
        """O servidor reiniciou (o seq voltou ao início): os quadros do buffer são da instância antiga e
        o seq deixa de servir de referência. As métricas da sessão continuam; se estava a reproduzir,
        começa aqui uma interrupção (normalmente já tinha começado, quando o servidor morreu)."""
        self._buffer.clear()
        self._highest = None
        self._previous = None
        if self.state == PLAYING:
            self.state = BUFFERING
            self._interrupted_at = now

    def _update_jitter(self, arrival, timestamp_ms):
        if self._previous is not None:
            previous_arrival, previous_timestamp = self._previous
            d = (arrival - previous_arrival) * 1000 - (timestamp_ms - previous_timestamp)
            self.jitter_ms += (abs(d) - self.jitter_ms) * config.QOE_JITTER_GAIN
        self._previous = (arrival, timestamp_ms)

    def tick(self, now):
        """Chamado a cada DATA_INTERVAL. Devolve o quadro JPEG a mostrar, ou None (mantém-se o anterior)."""
        with self._lock:
            frame = self._tick(now)
            self._window_min = min(self._window_min, len(self._buffer))
            return frame

    def _tick(self, now):
        """O tique propriamente dito (chamar com o lock)."""
        if self.state == IDLE:
            return None
        if len(self._buffer) > self.buffer_max:
            # No tique, e não a cada pacote: uma rajada chega quase toda entre dois tiques e é cortada de uma vez
            self._trim()
        if self.state == BUFFERING:
            if len(self._buffer) < self.buffer_frames:
                return None
            self.state = PLAYING
            self._next_seq = self._buffer[0][0]
            if self.first_frame_delay is None:
                self.first_frame_delay = now - self._requested_at
            if self._interrupted_at is not None:
                self.interruptions.append(now - self._interrupted_at)
                self._interrupted_at = None
        # A reproduzir
        if not self._buffer:
            # Buffer vazio: interrupção, só se retoma com o buffer cheio outra vez
            self.state = BUFFERING
            self._interrupted_at = now
            return None
        seq, frame = self._buffer[0]
        if seq > self._next_seq:
            # O quadro deste tique perdeu-se: fica o anterior, sem gastar o buffer
            self._next_seq += 1
            self.frozen += 1
            return None
        self._buffer.popleft()
        self._next_seq = seq + 1
        self.shown += 1
        return frame

    def buffer_window(self):
        """(mínimo, máximo) do buffer desde a chamada anterior, e recomeça a contar a partir do valor atual.
        O máximo é o de antes de um corte (_trim), para uma rajada aparecer no visualizador."""
        with self._lock:
            window = (self._window_min, self._window_max)
            self._window_min = self._window_max = len(self._buffer)
            return window

    # --- Métricas QoE ---

    def qoe(self, now):
        """Métricas da sessão atual. A interrupção em curso (se houver) conta com a duração até agora."""
        with self._lock:
            interruptions = list(self.interruptions)
            if self._interrupted_at is not None:
                interruptions.append(now - self._interrupted_at)
            total = self.received + self.lost
            return {
                "flow": self.flow,
                "state": self.state,
                "buffer": len(self._buffer),
                "received": self.received,
                "lost": self.lost,
                "loss_pct": 100.0 * self.lost / total if total else 0.0,
                "late": self.late,
                "skipped": self.skipped,
                "shown": self.shown,
                "frozen": self.frozen,
                "jitter_ms": self.jitter_ms,
                "first_frame_ms": None if self.first_frame_delay is None else self.first_frame_delay * 1000,
                "interruptions": len(interruptions),
                "interrupted_ms": sum(interruptions) * 1000,
                "longest_interruption_ms": max(interruptions, default=0.0) * 1000,
            }


def qoe_text(player, now):
    """Texto com as métricas QoE, para o comando "qoe" e para os logs."""
    q = player.qoe(now)
    if q["flow"] is None:
        return "QoE: nenhuma stream escolhida"
    first = "-" if q["first_frame_ms"] is None else f"{q['first_frame_ms']:.0f} ms"
    return (f"QoE {q['flow']} ({q['state']}, buffer {q['buffer']}): "
            f"perda {q['loss_pct']:.1f}% ({q['lost']} de {q['received'] + q['lost']}), "
            f"jitter {q['jitter_ms']:.1f} ms, 1.º quadro {first}, "
            f"interrupções {q['interruptions']} (total {q['interrupted_ms']:.0f} ms, "
            f"máx. {q['longest_interruption_ms']:.0f} ms), "
            f"mostrados {q['shown']}, congelados {q['frozen']}, atrasados {q['late']}, saltados {q['skipped']}")


class WindowError(Exception):
    """Não foi possível abrir a janela do cliente (ex.: sem ecrã). Definida aqui, e não em ott.client_window,
    para quem a apanha (ott.node) não ter de importar o Tkinter."""


def available_flows(state):
    """Fluxos que este nó conhece pelos ANNOUNCE (V6): os que têm rota. Um servidor que deixa de anunciar
    expira e desaparece da lista."""
    with state.lock:
        return sorted(state.routing.routes)


class ClientService:
    def __init__(self, state, routing, data_plane, logger, interval=config.DATA_INTERVAL):
        self.state = state
        self.routing = routing
        self.data_plane = data_plane
        self.logger = logger
        self.interval = interval
        self.player = Player()
        self._stop = threading.Event()
        self._thread = None

    # --- Modo sem janela ---

    def start(self):
        """Modo sem janela: uma thread chama poll() a cada DATA_INTERVAL e deita fora os quadros."""
        self._thread = threading.Thread(target=run_at_fixed_rate, name="cliente", daemon=True,
                                        args=(self._stop, self.interval, self.poll))
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join()

    def snapshot(self, now=None):
        """Estado do leitor para o visualizador (ott.snapshot): a QoE da sessão, o buffer e o seu mínimo e
        máximo desde a última leitura. Só lê o que o leitor já guarda; nada passa pela rede."""
        q = self.player.qoe(time.monotonic() if now is None else now)
        buffer_min, buffer_max = self.player.buffer_window()
        return {
            "flow": q["flow"], "state": q["state"], "buffer": q["buffer"],
            "buffer_min": buffer_min, "buffer_max": buffer_max,
            "target": self.player.buffer_frames, "limit": self.player.buffer_max,
            "loss_pct": round(q["loss_pct"], 2), "lost": q["lost"], "jitter_ms": round(q["jitter_ms"], 1),
            "first_frame_ms": None if q["first_frame_ms"] is None else round(q["first_frame_ms"]),
            "interruptions": q["interruptions"], "interrupted_ms": round(q["interrupted_ms"]),
            "longest_interruption_ms": round(q["longest_interruption_ms"]),
            "shown": q["shown"], "frozen": q["frozen"], "late": q["late"], "skipped": q["skipped"],
        }

    def poll(self):
        """Passa ao Player os pacotes que chegaram e dá um tique. Devolve o quadro a mostrar, ou None."""
        while True:
            try:
                packet = self.data_plane.local_queue.get_nowait()
            except queue.Empty:
                break
            self.player.receive(packet)
        return self.player.tick(time.monotonic())

    # --- Comandos (terminal e janela) ---

    def watch(self, flow):
        """Comando "ver <fluxo>": larga a stream atual (se houver) e pede a nova. Devolve o texto da resposta."""
        if FLOW_SEPARATOR not in flow:
            return f"fluxo inválido: {flow} (ex.: O1/filmeA). {self.streams_text()}"
        current = self.player.flow
        if flow == current:
            return f"já estás a ver {flow}"
        if current is not None:
            self._end_session()
        # O pedido conta a partir daqui: o tempo até ao 1.º quadro inclui a subida do ACTIVATE
        self.player.start(flow, time.monotonic())
        answer = self.routing.activate_local(flow)
        self.logger.info(f"cliente: a ver {flow}")
        return f"a ver {flow} ({answer})"

    def stop_watching(self):
        """Comando "parar": larga a stream atual."""
        if self.player.flow is None:
            return "não estás a ver nenhuma stream"
        flow = self.player.flow
        self._end_session()
        self.player.stop()
        return f"{flow} largado"

    def _end_session(self):
        """Regista as métricas finais da sessão e larga o fluxo no plano de controlo (DEACTIVATE)."""
        flow = self.player.flow
        self.logger.info(f"cliente: fim da sessão. {qoe_text(self.player, time.monotonic())}")
        self.routing.deactivate_local(flow)

    def streams_text(self):
        flows = available_flows(self.state)
        current = self.player.flow
        listed = ", ".join(f"{f} (a ver)" if f == current else f for f in flows) or "nenhuma (ainda sem ANNOUNCE)"
        return f"streams disponíveis: {listed}"

    def qoe_text(self):
        return qoe_text(self.player, time.monotonic())
