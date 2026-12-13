"""Transporte de controlo sobre UDP, com fiabilidade própria: dá as mesmas garantias que o TCP (ver base.py).

Cada mensagem de controlo (o mesmo JSON do TCP) vai num segmento com um cabeçalho de 14 bytes
(big-endian): versão (u8) | tipo (u8) | conn_id (u32) | seq (u32) | ack (u32) | JSON UTF-8.

Tipos de segmento:
- DATA: uma mensagem de controlo, com o nº de sequência seq (1, 2, 3, ... em cada sentido).
- ACK: confirma a mensagem seq; ack é o ACK cumulativo (todas as mensagens até ack chegaram).
- CLOSE: o canal foi fechado do outro lado (o equivalente ao FIN/RST do TCP).
- KEEPALIVE: sem conteúdo; só serve para o kernel do vizinho responder com ICMP se ele morreu.

Ligação (parecida com o TFTP): o HELLO é o DATA seq 1 de um canal novo, enviado para a porta de
controlo (5000) do vizinho. O listener cria um socket novo para o canal (porta efémera, "ligado" ao
vizinho com connect()) e é desse socket que sai tudo o resto, a começar pelo ACK do HELLO. Quem
iniciou a ligação aceita o primeiro segmento com o seu conn_id (escolhido ao acaso) e "liga" o seu
socket a esse endereço. Assim cada canal tem o seu próprio socket, tal como no TCP, e a porta 5000
só recebe HELLO.

Fiabilidade:
- Envio: janela deslizante de UDP_WINDOW números de sequência a partir da mais antiga sem ACK; cada mensagem é retransmitida quando o seu RTO expira
  (RTO calculado com SRTT/RTTVAR, como no TCP, e duplicado a cada retransmissão; o valor duplicado
  fica para as mensagens seguintes até haver uma medição válida, RFC 6298). Ao fim de
  UDP_MAX_RETRIES retransmissões sem ACK, o canal é dado como falhado.
- Receção: cada DATA é confirmado com um ACK (seletivo + cumulativo). As mensagens fora de ordem
  ficam guardadas até chegarem as que faltam; as repetidas são descartadas (mas confirmadas de novo).
- Falhas: um socket "ligado" recebe o ICMP "porta inacessível" que o kernel do vizinho envia quando
  o processo morreu (kill -9); o recv() seguinte dá ECONNREFUSED e o canal falha. Os KEEPALIVE a cada
  UDP_KEEPALIVE_INTERVAL garantem que isso acontece mesmo sem mensagens para enviar. Uma falha
  silenciosa (kill -STOP, link cortado) é detetada pelos probes (DEAD_TIMEOUT), como no TCP.

Threads por canal: leitora (recebe segmentos, envia ACK), escritora (envios, retransmissões e
KEEPALIVE) e de entrega (chama on_message pela ordem certa, depois de start()). Assim, um handler
lento não atrasa os ACK.
"""

import errno
import queue
import random
import socket
import struct
import threading
import time
from collections import deque

from ott import config
from ott.protocol import control
from ott.transport.base import ControlChannel, ControlListener, ControlTransport, TransportError

SEGMENT_VERSION = 1
HEADER = struct.Struct("!BBIII")

# Tipos de segmento
DATA = 1
ACK = 2
CLOSE = 3
KEEPALIVE = 4



class _End:
    """Último elemento da fila de entrega: fecho local (failure=False) ou falha do canal."""

    def __init__(self, reason, failure):
        self.reason = reason
        self.failure = failure


class SegmentError(Exception):
    """Datagrama que não é um segmento válido do transporte UDP."""


def encode_segment(kind, conn_id, seq=0, ack=0, payload=b""):
    return HEADER.pack(SEGMENT_VERSION, kind, conn_id, seq, ack) + payload


def decode_segment(data):
    """Devolve (tipo, conn_id, seq, ack, payload). Lança SegmentError se o datagrama for inválido."""
    if len(data) < HEADER.size:
        raise SegmentError(f"datagrama curto demais: {len(data)} bytes")
    version, kind, conn_id, seq, ack = HEADER.unpack_from(data)
    if version != SEGMENT_VERSION:
        raise SegmentError(f"versão não suportada: {version}")
    if kind not in (DATA, ACK, CLOSE, KEEPALIVE):
        raise SegmentError(f"tipo de segmento desconhecido: {kind}")
    return kind, conn_id, seq, ack, data[HEADER.size:]


def close_socket(sock):
    """Fecha um socket UDP e liberta já a porta.

    close() sozinho não acorda uma thread bloqueada em recvfrom(), e o kernel só liberta a porta quando
    essa chamada termina (até UDP_RECV_TIMEOUT depois): um nó reiniciado logo a seguir não conseguia
    voltar a abrir a porta de controlo. shutdown() acorda-a já (no UDP não ligado lança ENOTCONN, mas
    mesmo assim acorda quem espera).
    """
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    sock.close()


def new_conn_id():
    return random.randint(1, 2 ** 32 - 1)


class _InFlight:
    """Uma mensagem enviada e ainda sem ACK."""
    __slots__ = ("data", "first_sent", "deadline", "retries")

    def __init__(self, data, now, rto):
        self.data = data
        self.first_sent = now
        self.deadline = now + rto
        self.retries = 0


class UdpChannel(ControlChannel):
    """Canal de controlo a UM vizinho, com o seu próprio socket UDP.

    peer_addr: endereço (ip, porta) para onde enviar. Se connected=False (quem iniciou a ligação),
    é a porta de controlo do vizinho, e o endereço do canal do outro lado é aprendido do primeiro
    segmento com o nosso conn_id.
    """

    def __init__(self, neighbor_id, peer_ip, sock, peer_addr, conn_id, on_message, on_closed, logger,
                 connected, next_recv_seq=1):
        super().__init__(neighbor_id, peer_ip, on_message, on_closed)
        self._sock = sock
        self._peer_addr = peer_addr
        self._connected = connected
        self.conn_id = conn_id
        self._logger = logger
        self._cond = threading.Condition()
        self._closed = False
        self._closed_locally = False    # close() chamado aqui (e não uma falha)
        self._started = False
        self._close_reason = None
        # Envio
        self._queue = deque()           # bytes JSON à espera de vaga na janela
        self._in_flight = {}            # seq -> _InFlight
        self._next_seq = 1
        self._srtt = None
        self._rttvar = None
        self._rto = config.UDP_RTO_INITIAL
        self._last_tx = time.monotonic()
        # Receção
        self._expected = next_recv_seq  # próximo seq a entregar
        self._out_of_order = {}         # seq -> mensagem já validada
        self._inbox = queue.Queue()     # mensagens por ordem: handshake (antes de start) ou entrega
        self._sock.settimeout(config.UDP_RECV_TIMEOUT)
        threading.Thread(target=self._reader_loop, name=f"udp-reader-{conn_id:08x}", daemon=True).start()
        threading.Thread(target=self._writer_loop, name=f"udp-writer-{conn_id:08x}", daemon=True).start()

    # --- Interface ControlChannel ---

    def start(self):
        with self._cond:
            if self._started:
                return
            self._started = True
        threading.Thread(target=self._delivery_loop, name=f"udp-deliver-{self.neighbor_id}", daemon=True).start()

    def respond(self, msg):
        """Envia a mensagem e só volta quando o vizinho confirmar a receção (no máximo HELLO_TIMEOUT).

        Esperar pelo ACK dá a mesma garantia que o TCP: um HELLO_REJECT seguido de close() chega ao vizinho.
        """
        if not self.send(msg):
            raise TransportError(self._close_reason or "canal fechado")
        if not self.flush(config.HELLO_TIMEOUT):
            raise TransportError(self._close_reason or "sem confirmação de receção")

    def receive_handshake(self, timeout):
        try:
            item = self._inbox.get(timeout=timeout)
        except queue.Empty:
            raise TransportError("timed out") from None
        if isinstance(item, _End):
            self._inbox.put(item)       # quem chamar a seguir (ou a entrega, depois de start) também o vê
            raise TransportError(item.reason)
        return item

    def send(self, msg):
        try:
            data = control.encode_udp(msg)
        except (TypeError, ValueError) as e:
            self._logger.error(f"mensagem de controlo impossível de codificar: {e}")
            return False
        if len(data) > config.UDP_MAX_PAYLOAD:
            self._logger.error(f"mensagem {msg.get('type')} demasiado grande para um datagrama: {len(data)} bytes")
            return False
        with self._cond:
            if self._closed or len(self._queue) + len(self._in_flight) >= config.SEND_QUEUE_MAX:
                return False
            self._queue.append(data)
            self._cond.notify_all()
        return True

    def flush(self, timeout):
        """Espera que tudo o que foi enviado tenha ACK. Devolve True se conseguiu."""
        deadline = time.monotonic() + timeout
        with self._cond:
            while self._queue or self._in_flight:
                remaining = deadline - time.monotonic()
                if self._closed or remaining <= 0:
                    return False
                self._cond.wait(remaining)
            return not self._closed

    def close(self):
        if self._mark_closed("fechado localmente", local=True):
            self._release(_End("fechado localmente", failure=False), send_close=True)

    @property
    def closed(self):
        with self._cond:
            return self._closed

    def pending(self):
        with self._cond:
            return len(self._queue) + len(self._in_flight)

    # --- Fecho ---

    def _mark_closed(self, reason, local=False):
        """Devolve True só à primeira chamada: é o que garante um único on_closed."""
        with self._cond:
            if self._closed:
                return False
            self._closed = True
            self._closed_locally = local
            self._close_reason = reason
            self._cond.notify_all()
            return True

    def _release(self, end, send_close):
        if send_close:
            # Aviso ao vizinho, sem garantia de entrega: se se perder, ele descobre pelo ICMP
            # (o socket já não existe) ou pelos probes
            self._transmit(encode_segment(CLOSE, self.conn_id))
        self._inbox.put(end)
        close_socket(self._sock)

    def _fail(self, reason):
        """Falha do canal. on_closed é chamado pela thread de entrega, depois das mensagens que já
        chegaram (ex.: o LEAVE que o vizinho enviou antes do CLOSE é tratado como "saiu").
        Antes de start(), a falha chega a quem espera no handshake (TransportError)."""
        # Um erro causado pelo nosso próprio close() não é uma falha do vizinho
        if self._mark_closed(reason):
            self._release(_End(reason, failure=True), send_close=False)

    # --- Envio ---

    def _transmit(self, data):
        """Envia um segmento. Devolve False se o socket já não serve."""
        try:
            if self._connected:
                self._sock.send(data)
            else:
                self._sock.sendto(data, self._peer_addr)
            return True
        except ConnectionRefusedError:
            # ICMP de um envio anterior: o vizinho já não tem o canal (tratado pela leitora no recv)
            return True
        except OSError as e:
            if e.errno in (errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ENOBUFS):
                return True             # transitório (ex.: rotas a convergir): a retransmissão trata
            return False

    def _writer_loop(self):
        while True:
            to_send = []
            with self._cond:
                if self._closed:
                    return
                now = time.monotonic()
                # Mensagens novas, enquanto houver vaga na janela
                while self._queue and self._window_open():
                    seq = self._next_seq
                    self._next_seq += 1
                    payload = self._queue.popleft()
                    segment = encode_segment(DATA, self.conn_id, seq, self._expected - 1, payload)
                    self._in_flight[seq] = _InFlight(segment, now, self._rto)
                    to_send.append(segment)
                # Retransmissões. RFC 6298 (5.5): o RTO duplicado fica para as mensagens seguintes até
                # haver uma medição válida. Sem isto, com um RTT maior do que o RTO, todas as mensagens
                # eram retransmitidas, nenhuma dava medição (Karn) e o RTO nunca subia
                backed_off = False
                for seq, item in self._in_flight.items():
                    if item.deadline > now:
                        continue
                    if item.retries >= config.UDP_MAX_RETRIES:
                        to_send = None
                        break
                    if not backed_off:
                        # Uma vez por volta: várias mensagens expiradas juntas são o mesmo sinal
                        self._rto = min(self._rto * 2, config.UDP_RTO_MAX)
                        backed_off = True
                    item.retries += 1
                    item.deadline = now + self._rto
                    to_send.append(item.data)
                if to_send is not None:
                    if not to_send and now - self._last_tx >= config.UDP_KEEPALIVE_INTERVAL:
                        to_send.append(encode_segment(KEEPALIVE, self.conn_id))
                    if to_send:
                        self._last_tx = now
            if to_send is None:
                self._fail(f"sem confirmação após {config.UDP_MAX_RETRIES} retransmissões")
                return
            for segment in to_send:
                if not self._transmit(segment):
                    self._fail("erro de escrita")
                    return
            with self._cond:
                if self._closed:
                    return
                if self._queue and self._window_open():
                    continue
                wake = self._last_tx + config.UDP_KEEPALIVE_INTERVAL
                if self._in_flight:
                    wake = min(wake, min(item.deadline for item in self._in_flight.values()))
                timeout = wake - time.monotonic()
                if timeout > 0:
                    self._cond.wait(timeout)

    def _window_open(self):
        """Com o lock: o próximo seq cabe na janela? A janela vai da mensagem mais antiga sem ACK até
        UDP_WINDOW à frente, e não só UDP_WINDOW mensagens em voo: com ACK seletivos, as mensagens em voo
        podiam espalhar-se para lá da janela de receção do vizinho, que as descartava."""
        base = min(self._in_flight) if self._in_flight else self._next_seq
        return self._next_seq < base + config.UDP_WINDOW

    def _handle_ack(self, seq, cumulative):
        now = time.monotonic()
        with self._cond:
            item = self._in_flight.pop(seq, None)
            # Karn: só as mensagens nunca retransmitidas dão uma medição de RTT sem ambiguidade
            if item is not None and item.retries == 0:
                self._update_rto(now - item.first_sent)
            for old in [s for s in self._in_flight if s <= cumulative]:
                del self._in_flight[old]
            self._cond.notify_all()

    def _update_rto(self, rtt):
        """RFC 6298, com os mesmos pesos das métricas (RTT_ALPHA, RTTVAR_BETA)."""
        if self._srtt is None:
            self._srtt, self._rttvar = rtt, rtt / 2
        else:
            self._rttvar = (1 - config.RTTVAR_BETA) * self._rttvar + config.RTTVAR_BETA * abs(self._srtt - rtt)
            self._srtt = (1 - config.RTT_ALPHA) * self._srtt + config.RTT_ALPHA * rtt
        self._rto = min(max(self._srtt + 4 * self._rttvar, config.UDP_RTO_MIN), config.UDP_RTO_MAX)

    # --- Receção ---

    def _reader_loop(self):
        while True:
            try:
                data, addr = self._sock.recvfrom(config.UDP_MAX_SEGMENT)
            except socket.timeout:
                if self.closed:
                    return
                continue
            except ConnectionRefusedError:
                self._fail("o vizinho já não está à escuta (ICMP porta inacessível)")
                return
            except OSError as e:
                if self.closed:
                    return
                if e.errno in (errno.EHOSTUNREACH, errno.ENETUNREACH):
                    continue
                self._fail(f"erro de leitura: {e}")
                return
            if self.closed:
                return
            try:
                kind, conn_id, seq, ack, payload = decode_segment(data)
            except SegmentError as e:
                self._logger.debug(f"datagrama inválido de {addr[0]} no controlo: {e}")
                continue
            if conn_id != self.conn_id:
                continue                # resto de um canal antigo que usou a mesma porta
            if not self._connected:
                self._learn_peer(addr)
            if kind == ACK:
                self._handle_ack(seq, ack)
            elif kind == DATA:
                if not self._handle_data(seq, ack, payload):
                    return
            elif kind == CLOSE:
                self._fail("ligação fechada")
                return
            # KEEPALIVE: nada a fazer

    def _learn_peer(self, addr):
        """Quem iniciou a ligação: o canal do outro lado responde de uma porta própria."""
        try:
            self._sock.connect(addr)
        except OSError:
            return
        with self._cond:
            self._peer_addr = addr
            self._connected = True

    def _handle_data(self, seq, cumulative, payload):
        """Trata um DATA. Devolve False se o canal falhou (mensagem inválida)."""
        self._handle_ack(0, cumulative)  # ACK cumulativo que vem com os dados
        with self._cond:
            if seq >= self._expected + config.UDP_WINDOW:
                return True             # fora da janela de receção: sem ACK, será retransmitido
            known = seq < self._expected or seq in self._out_of_order
        if not known:
            try:
                msg = control.decode_udp(payload)
                control.validate(msg)
            except control.ProtocolError as e:
                self._fail(f"mensagem inválida: {e}")
                return False
        deliver = []
        with self._cond:
            if not known and seq >= self._expected:
                self._out_of_order[seq] = msg
            while self._expected in self._out_of_order:
                deliver.append(self._out_of_order.pop(self._expected))
                self._expected += 1
            ack_segment = encode_segment(ACK, self.conn_id, seq, self._expected - 1)
        # O ACK sai antes da entrega: o vizinho fica a saber já, mesmo que o handler demore
        self._transmit(ack_segment)
        for msg in deliver:
            self._inbox.put(msg)
        return True

    def _delivery_loop(self):
        while True:
            msg = self._inbox.get()
            if isinstance(msg, _End):
                if msg.failure:
                    self._on_closed(self.neighbor_id, msg.reason)
                return
            if self._closed_locally:
                return                  # como no TCP: depois de close() nada mais é entregue
            self._on_message(self.neighbor_id, msg)

    def _ack_hello(self):
        """O listener recebeu outra vez o HELLO (o nosso ACK perdeu-se): confirmar de novo."""
        self._transmit(encode_segment(ACK, self.conn_id, 1, self._expected - 1))


class UdpListener(ControlListener):
    """Recebe os HELLO na porta de controlo e cria um canal (com socket próprio) para cada um."""

    def __init__(self, bind_ip, port, on_channel, on_message, on_closed, logger):
        self._bind_ip = bind_ip
        self._port = port
        self._on_channel = on_channel
        self._on_message = on_message
        self._on_closed = on_closed
        self._logger = logger
        self._sock = None
        self._closing = False
        self._recent = {}               # (endereço, conn_id) -> (canal, instante): HELLO repetidos

    def start(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind((self._bind_ip, self._port))
        self._sock.settimeout(config.UDP_RECV_TIMEOUT)
        threading.Thread(target=self._receive_loop, name="control-accept", daemon=True).start()
        self._logger.info(f"controlo (UDP) à escuta em {self._bind_ip}:{self._port}")

    def close(self):
        self._closing = True
        if self._sock is not None:
            close_socket(self._sock)

    def _receive_loop(self):
        while not self._closing:
            try:
                data, addr = self._sock.recvfrom(config.UDP_MAX_SEGMENT)
            except socket.timeout:
                continue
            except OSError as e:
                if self._closing:
                    return
                # Ex.: ICMP de um CLOSE enviado por este socket; não pode parar o listener
                self._logger.debug(f"erro na receção do controlo: {e}")
                continue
            if self._closing:
                return
            try:
                self._handle(data, addr)
            except Exception:
                self._logger.exception(f"erro a tratar um HELLO de {addr[0]}")

    def _handle(self, data, addr):
        try:
            kind, conn_id, seq, _, payload = decode_segment(data)
        except SegmentError as e:
            self._logger.debug(f"datagrama inválido de {addr[0]} na porta de controlo: {e}")
            return
        if kind != DATA or seq != 1:
            return                      # só o HELLO (DATA seq 1) vem para esta porta
        now = time.monotonic()
        self._forget_old(now)
        known = self._recent.get((addr, conn_id))
        if known is not None:
            channel = known[0]
            if not channel.closed:
                channel._ack_hello()
            return
        try:
            msg = control.decode_udp(payload)
            control.validate(msg)
        except control.ProtocolError as e:
            self._logger.warning(f"ligação de {addr[0]} sem HELLO válido: {e}")
            return
        if msg["type"] != control.HELLO:
            self._logger.warning(f"esperava HELLO de {addr[0]}, recebi {msg['type']}")
            return
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.bind((self._bind_ip, 0))
            sock.connect(addr)
        except OSError as e:
            sock.close()
            self._logger.warning(f"não foi possível criar o canal para {addr[0]}: {e}")
            return
        channel = UdpChannel(msg["src"], addr[0], sock, addr, conn_id, self._on_message, self._on_closed,
                             self._logger, connected=True, next_recv_seq=2)
        self._recent[(addr, conn_id)] = (channel, now)
        channel._ack_hello()
        threading.Thread(target=self._on_channel, args=(channel, msg),
                         name=f"hello-{addr[0]}", daemon=True).start()

    def _forget_old(self, now):
        for key in [k for k, (_, t) in self._recent.items() if now - t > config.UDP_HELLO_MEMORY]:
            del self._recent[key]


class UdpTransport(ControlTransport):
    def __init__(self, on_message, on_closed, logger, bind_ip=config.ANY_IP):
        super().__init__(on_message, on_closed)
        self._logger = logger
        self._bind_ip = bind_ip

    def listen(self, port, on_channel):
        return UdpListener(self._bind_ip, port, on_channel, self._on_message, self._on_closed, self._logger)

    def connect(self, ip, port, hello_msg, timeout):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            # Sair pelo IP --bind: o vizinho vê-nos com o IP certo (essencial nos testes em 127.0.0.x)
            sock.bind((self._bind_ip, 0))
        except OSError as e:
            sock.close()
            raise TransportError(str(e)) from e
        # O id do vizinho só se sabe pela resposta; até lá o canal não entrega nada a on_message
        channel = UdpChannel(None, ip, sock, (ip, port), new_conn_id(), self._on_message, self._on_closed,
                             self._logger, connected=False)
        if not channel.send(hello_msg):
            channel.close()
            raise TransportError("HELLO impossível de enviar")
        try:
            reply = channel.receive_handshake(timeout)
        except TransportError as e:
            channel.close()
            if str(e) == "timed out":
                raise TransportError("sem resposta ao HELLO (timed out)") from None
            raise
        channel.neighbor_id = reply["src"]
        return channel, reply


def request(ip, port, msg, timeout, bind_ip=config.ANY_IP):
    """Pedido/resposta sem canal (REGISTER -> NEIGHBORS do bootstrapper): um JSON por datagrama.

    Repete o pedido a cada UDP_REQUEST_RETRY s até haver resposta, no máximo timeout s.
    Devolve a resposta validada; lança TransportError se não houver resposta.
    """
    deadline = time.monotonic() + timeout
    data = control.encode_udp(msg)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        try:
            sock.bind((bind_ip, 0))
            # Socket "ligado": um destino sem ninguém à escuta dá ECONNREFUSED (ICMP) em vez de esperar
            sock.connect((ip, port))
        except OSError as e:
            raise TransportError(str(e)) from e
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TransportError("timed out")
            try:
                sock.send(data)
                sock.settimeout(min(config.UDP_REQUEST_RETRY, remaining))
                reply = control.decode_udp(sock.recv(config.UDP_MAX_SEGMENT))
                control.validate(reply)
                return reply
            except socket.timeout:
                continue
            except ConnectionRefusedError:
                raise TransportError("ninguém à escuta (ICMP porta inacessível)") from None
            except control.ProtocolError as e:
                raise TransportError(f"resposta inválida: {e}") from e
            except OSError as e:
                raise TransportError(str(e)) from e


class RequestServer:
    """Lado servidor de request(): cada datagrama é um pedido, e handler(msg, ip) devolve a resposta.

    Sem estado entre pedidos, por isso um pedido repetido (resposta perdida) recebe a mesma resposta.
    """

    def __init__(self, bind_ip, port, handler, logger):
        self._handler = handler
        self._logger = logger
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind((bind_ip, port))
        self._sock.settimeout(config.UDP_RECV_TIMEOUT)
        self.address = self._sock.getsockname()
        self._stopping = False

    def serve_forever(self):
        while not self._stopping:
            try:
                data, addr = self._sock.recvfrom(config.UDP_MAX_SEGMENT)
            except socket.timeout:
                continue
            except OSError as e:
                if self._stopping:
                    return
                self._logger.debug(f"erro na receção de pedidos: {e}")
                continue
            if self._stopping:
                return
            try:
                msg = control.decode_udp(data)
                control.validate(msg)
            except control.ProtocolError as e:
                self._logger.warning(f"pedido inválido de {addr[0]}: {e}")
                continue
            reply = self._handler(msg, addr[0])
            try:
                self._sock.sendto(control.encode_udp(reply), addr)
            except OSError as e:
                self._logger.warning(f"resposta a {addr[0]} não enviada: {e}")

    def stop(self):
        self._stopping = True
        close_socket(self._sock)
