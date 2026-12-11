"""Plano de dados (Fase 4): recebe pacotes UDP, aplica a verificação RPF e o TTL, e replica-os para os
Destinos do fluxo.

O plano de dados SEGUE a tabela construída pelo plano de controlo (ott.routing) e nunca a altera:
- Origem (routes[fluxo]["upstream"]): o único vizinho de quem se aceitam pacotes desse fluxo (RPF).
- Destinos (routes[fluxo]["destinations"]): para onde se replica cada pacote; "local" é o cliente
  deste nó, que recebe os pacotes numa fila (consumida na Fase 5 pelo cliente de vídeo).

Por cada pacote recebido na porta DATA_PORT:
1. descodificar o cabeçalho (ott.protocol.data); um pacote mal formado é descartado;
2. RPF: o emissor (campo src, reescrito em cada salto) tem de ser a Origem do fluxo. Usa-se o src e não
   o IP de origem porque no CORE um nó tem várias interfaces. Um pacote que chegue por outro vizinho
   seguiu um ramo que não é o deste nó (rotas em transição): reenviá-lo duplicava-o ou fazia-o circular;
3. entregar ao cliente local, se "local" estiver nos Destinos;
4. TTL: um pacote com TTL 0 já não é reenviado (protege dos ciclos momentâneos entre rondas);
5. replicar: uma cópia para cada vizinho dos Destinos, com src = este nó e TTL - 1.

Make-before-break (Fase 6): durante uma troca de Origem o RPF aceita também a Origem antiga (a tabela
decide, RoutingTable.data_from), e os pacotes que chegam repetidos pelos dois caminhos (seq já visto)
são descartados. O 1.º pacote pela Origem nova termina a troca: a tabela pede o DEACTIVATE à antiga, que
o plano de dados manda enviar com on_actions (fora do lock).

O servidor gera os pacotes (ott.server) com send_from_server, que só envia para os Destinos da rota
local do fluxo: sem clientes não há Destinos, e sem Destinos não há tráfego.

Concorrência: a tabela de rotas lê-se com o lock global (copiam-se os Destinos e os IPs), e os envios
fazem-se depois de o largar. Os contadores têm um lock próprio, porque são atualizados pela thread de
receção e pela do servidor.
"""

import collections
import queue
import socket
import threading
import time

from ott import config
from ott.protocol.control import ProtocolError
from ott.protocol.data import TYPE_DATA, pack_data, seq_restarted, unpack_data
from ott.routing import LOCAL

# Contadores por fluxo, para o comando "dados" e para os logs
COUNTERS = ("sent", "received", "forwarded", "rpf", "ttl", "no_route", "duplicate", "delivered", "lost", "late")
COUNTER_NAMES = {
    "sent": "gerados", "received": "recebidos", "forwarded": "reenviados", "rpf": "descartados RPF",
    "ttl": "descartados TTL", "no_route": "sem rota",
    "duplicate": "repetidos (make-before-break)", "delivered": "entregues ao cliente",
    "lost": "perdidos (buracos no seq)", "late": "atrasados/duplicados",
}

# Pacote entregue ao cliente local
LocalPacket = collections.namedtuple("LocalPacket", ["flow", "seq", "timestamp_ms", "payload", "arrival"])


class DataPlane:
    def __init__(self, state, logger, bind_ip=config.ANY_IP, port=config.DATA_PORT, on_actions=None):
        self.state = state
        # Chamada (sem o lock) quando a tabela de rotas tem mensagens a enviar: o fim de uma troca
        # make-before-break (RoutingService.send_pending_actions)
        self.on_actions = on_actions
        self.logger = logger
        self.bind_ip = bind_ip
        self.port = port
        self.local_queue = queue.Queue(maxsize=config.LOCAL_QUEUE_MAX)
        self._sock = None
        self._thread = None
        self._stop = threading.Event()
        self._stats_lock = threading.Lock()
        self._stats = {}                # fluxo -> {contador: valor}
        self._last_local_seq = {}       # fluxo -> último seq entregue ao cliente local
        self._last_seq = {}             # fluxo -> maior seq aceite (para os repetidos numa troca)

    # --- Arranque e paragem ---

    def start(self):
        # Sem SO_REUSEADDR: em UDP deixaria dois nós partilharem a porta sem dar erro
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self._sock.bind((self.bind_ip, self.port))
        except OSError:
            self._sock.close()
            raise
        # close() não acorda um recvfrom() bloqueado: o timeout permite à thread ver o pedido de paragem
        self._sock.settimeout(config.DATA_RECV_TIMEOUT)
        self._thread = threading.Thread(target=self._recv_loop, name="dados", daemon=True)
        self._thread.start()
        self.logger.info(f"plano de dados à escuta em {self.bind_ip}:{self.port}")

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        if self._sock is not None:
            self._sock.close()

    # --- Servidor ---

    def send_from_server(self, flow, seq, payload):
        """Envia um pacote novo de um fluxo deste servidor para os Destinos da rota local.
        Devolve True se o pacote foi gerado, False se o fluxo não tem Destinos (sem clientes, sem tráfego)."""
        with self.state.lock:
            route = self.state.routing.routes.get(flow)
            if route is None or route["upstream"] is not None:
                return False            # não é um fluxo deste servidor
            targets, local = self._targets(route)
        if not targets and not local:
            return False
        timestamp_ms = int(time.time() * 1000)
        packet = pack_data(self.state.node_id, flow, seq, timestamp_ms, config.TTL, payload)
        self._count(flow, "sent")
        if local:
            # O servidor também pode ser cliente das suas próprias streams
            self._deliver_local(flow, seq, timestamp_ms, payload)
        self._send_copies(flow, packet, targets)
        return True

    # --- Receção e reencaminhamento ---

    def _recv_loop(self):
        while not self._stop.is_set():
            try:
                data, _ = self._sock.recvfrom(config.DATA_MAX_SIZE)
            except socket.timeout:
                continue
            except OSError as e:
                if not self._stop.is_set():
                    self.logger.warning(f"erro a receber dados: {e}")
                continue
            self.handle_packet(data)

    def handle_packet(self, data):
        """Trata um datagrama recebido na porta de dados (passos 1 a 5 do cabeçalho do módulo)."""
        try:
            p = unpack_data(data)
        except ProtocolError as e:
            self.logger.debug(f"pacote de dados inválido: {e}")
            return
        if p.type != TYPE_DATA:
            self.logger.debug(f"pacote de dados de tipo desconhecido: {p.type}")
            return
        self._count(p.flow, "received")

        with self.state.lock:
            table = self.state.routing
            route = table.routes.get(p.flow)
            if route is None:
                reason, switching, actions = "no_route", False, False
            else:
                accepted, switching = table.data_from(p.flow, p.src)
                actions = bool(table.outbox)
                reason = None if accepted else "rpf"
            if reason is None:
                targets, local = self._targets(route)
                metrics = self.state.link_metrics.get(p.src)
                if metrics is not None:
                    # Medição passiva do débito e dos quadros recebidos (LinkMetrics.update_passive)
                    metrics.record_data_bytes(len(data), time.monotonic(), p.flow)
        if actions and self.on_actions is not None:
            self.on_actions()
        if reason is not None:
            self._count(p.flow, reason)
            upstream = None if route is None else route["upstream"]
            self.logger.debug(f"pacote {p.flow} #{p.seq} de {p.src} descartado "
                              f"({'sem rota' if route is None else f'RPF: a Origem é {upstream}'})")
            return
        if self._is_duplicate(p.flow, p.seq, switching):
            self._count(p.flow, "duplicate")
            return

        if local:
            self._deliver_local(p.flow, p.seq, p.timestamp_ms, p.payload)
        if not targets:
            return
        if p.ttl == 0:
            self._count(p.flow, "ttl")
            self.logger.debug(f"pacote {p.flow} #{p.seq} descartado: TTL esgotado")
            return
        packet = pack_data(self.state.node_id, p.flow, p.seq, p.timestamp_ms, p.ttl - 1, p.payload)
        self._count(p.flow, "forwarded", self._send_copies(p.flow, packet, targets))

    def _is_duplicate(self, flow, seq, switching):
        """Guarda o maior seq aceite do fluxo e diz se o pacote é repetido. Só se descarta durante uma
        troca make-before-break (o mesmo pacote pode chegar pelos dois caminhos); fora dela, um pacote
        fora de ordem segue como antes (o cliente é que decide se ainda serve)."""
        with self._stats_lock:
            last = self._last_seq.get(flow)
            if last is None or seq > last or seq_restarted(last, seq):
                self._last_seq[flow] = seq
                return False
            return switching

    def _targets(self, route):
        """Chamar com o lock. Devolve ([(vizinho, ip)] dos Destinos que estão "up", True se "local" é Destino)."""
        targets = []
        for destination in sorted(route["destinations"]):
            if destination == LOCAL:
                continue
            neighbor = self.state.neighbors.get(destination)
            if neighbor is not None and neighbor.status == "up":
                targets.append((destination, neighbor.ip))
        return targets, LOCAL in route["destinations"]

    def _send_copies(self, flow, packet, targets):
        """Envia uma cópia do pacote a cada Destino (sem o lock). Devolve quantas saíram."""
        sent = 0
        for neighbor_id, ip in targets:
            try:
                self._send_bytes(packet, ip)
                sent += 1
            except OSError as e:
                # Ex.: rede inalcançável com um link em baixo: o pacote perde-se, como qualquer pacote UDP
                self.logger.debug(f"pacote {flow} para {neighbor_id} ({ip}) não enviado: {e}")
        return sent

    def _send_bytes(self, packet, ip):
        self._sock.sendto(packet, (ip, self.port))

    # --- Cliente local ---

    def _deliver_local(self, flow, seq, timestamp_ms, payload):
        """Põe o pacote na fila do cliente local. Conta os buracos no seq como perdas e descarta os
        atrasados ou duplicados (um quadro mais antigo que o último entregue já não serve, em tempo real).
        Um seq muito abaixo do último é um servidor reiniciado: a contagem recomeça nesse seq."""
        with self._stats_lock:
            last = self._last_local_seq.get(flow)
            if seq_restarted(last, seq):
                self.logger.info(f"{flow}: seq {seq} depois do {last}: servidor reiniciado, a contagem recomeça")
                last = None
            if last is not None and seq <= last:
                self._count_locked(flow, "late")
                return
            if last is not None and seq > last + 1:
                self._count_locked(flow, "lost", seq - last - 1)
            self._last_local_seq[flow] = seq
            self._count_locked(flow, "delivered")
        item = LocalPacket(flow, seq, timestamp_ms, payload, time.monotonic())
        try:
            self.local_queue.put_nowait(item)
        except queue.Full:
            # Ninguém está a consumir depressa o suficiente: o mais antigo deixa de interessar
            try:
                self.local_queue.get_nowait()
            except queue.Empty:
                pass
            try:
                self.local_queue.put_nowait(item)
            except queue.Full:
                pass

    # --- Contadores ---

    def _count(self, flow, counter, n=1):
        with self._stats_lock:
            self._count_locked(flow, counter, n)

    def _count_locked(self, flow, counter, n=1):
        stats = self._stats.setdefault(flow, dict.fromkeys(COUNTERS, 0))
        stats[counter] += n

    def stats(self):
        """Cópia dos contadores: {fluxo: {contador: valor}}."""
        with self._stats_lock:
            return {flow: dict(counters) for flow, counters in self._stats.items()}


def data_text(state, data_plane):
    """Texto com os contadores do plano de dados, para o comando "dados" e para os logs."""
    stats = data_plane.stats()
    lines = [f"Dados de {state.node_id}: {len(stats)} fluxos"]
    for flow, counters in sorted(stats.items()):
        shown = ", ".join(f"{COUNTER_NAMES[c]} {counters[c]}" for c in COUNTERS if counters[c])
        lines.append(f"  {flow}: {shown or '-'}")
    return "\n".join(lines)
