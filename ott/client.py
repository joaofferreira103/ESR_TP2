"""Papel cliente: recebe quadros do plano de dados, mantém o buffer de reprodução, mostra o vídeo e recolhe métricas QoE.

Este módulo tem, para já, só o Player: a lógica do leitor, sem rede, sem threads e sem janela, testável
como a RoutingTable. Quem o usa (modo sem janela ou janela Tkinter) só tem de:
- start(fluxo, agora) quando o utilizador escolhe uma stream, e stop() quando a larga;
- receive(pacote) para cada pacote que o plano de dados entrega ao cliente local;
- tick(agora) a cada DATA_INTERVAL (50 ms): devolve o quadro JPEG a mostrar, ou None (fica o anterior).

Buffer de reprodução (V7): o leitor só começa a mostrar quando tem CLIENT_BUFFER_FRAMES quadros (~250 ms).
Se o buffer esvaziar (deixam de chegar quadros), a imagem fica parada até voltar a ter CLIENT_BUFFER_FRAMES
quadros: é uma interrupção, e a sua duração é medida.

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
import threading

from ott import config
from ott.protocol.data import seq_restarted

# Estados do leitor
IDLE = "parado"
BUFFERING = "a encher o buffer"
PLAYING = "a reproduzir"


class Player:
    def __init__(self, buffer_frames=config.CLIENT_BUFFER_FRAMES):
        self.buffer_frames = buffer_frames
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
        self.shown = 0                      # quadros mostrados
        self.frozen = 0                     # tiques em que o quadro do seq se perdeu e ficou o anterior
        self.jitter_ms = 0.0
        self.interruptions = []             # durações (s) das interrupções já terminadas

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
            if self.state == IDLE:
                return None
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
            f"mostrados {q['shown']}, congelados {q['frozen']}, atrasados {q['late']}")
