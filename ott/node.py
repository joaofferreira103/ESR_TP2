"""Ponto de entrada do nó overlay (python3 -m ott.node): lê a linha de comando, regista-se no bootstrapper e arranca as threads.

Uso: python3 -m ott.node <ID> <ip_bootstrapper> [--bind <ip>] [--server --streams nome=ficheiro.Mjpeg,...] [--client [--no-gui]]

Comandos no terminal: "vizinhos" mostra o estado; "metricas" mostra as métricas por vizinho; "candidatos" mostra os candidatos de reparação; "rotas" mostra as rotas e os candidatos de cada servidor; "ativar <fluxo>" / "desativar <fluxo>" pedem / largam um fluxo (ex.: O1/filmeA) para o cliente local; "ping <fluxo>" (só no servidor) envia um PING pela árvore ativa; "dados" mostra os contadores do plano de dados; "sair" termina (Ctrl+C também).
Só com --client: "ver" mostra as streams disponíveis; "ver <fluxo>" passa a ver essa stream (larga a anterior); "parar" larga a stream; "qoe" mostra as métricas de qualidade de experiência.
"""

import argparse
import signal
import sys
import threading
import time

from ott import config
from ott.client import ClientService, WindowError
from ott.forwarding import DataPlane, data_text
from ott.log import get_logger
from ott.metrics import ProbeService, metrics_text
from ott.neighbors import NeighborManager
from ott.protocol import control
from ott.repair import OverlayRepair, candidates_text
from ott.routing import FLOW_SEPARATOR, RoutingService, routes_text
from ott.scheduler import Scheduler
from ott.server import StreamServer, VideoError
from ott.snapshot import build_snapshot, write_snapshot
from ott.state import NodeState
from ott.transport import udp
from ott.transport.base import TransportError
from ott.transport.tcp import TcpTransport


def create_transport(kind, bind_ip, on_message, on_closed, logger):
    """Fábrica: o único sítio que escolhe a implementação do transporte de controlo."""
    if kind == "udp":
        return udp.UdpTransport(on_message, on_closed, logger, bind_ip)
    if kind == "tcp":
        return TcpTransport(on_message, on_closed, logger, bind_ip)
    raise ValueError(f"transporte de controlo desconhecido: {kind}")


class Node:
    def __init__(self, node_id, bootstrapper_ip, bind_ip):
        self.node_id = node_id
        self.bootstrapper_ip = bootstrapper_ip
        self.bind_ip = bind_ip
        self.logger = get_logger(node_id)
        self.state = NodeState(node_id)
        # Transporte de controlo entre vizinhos: o que o bootstrapper indicar no NEIGHBORS (register).
        # O NeighborManager só cria o transporte em start(), já depois do registo
        self.control_transport = config.CONTROL_TRANSPORT
        self.neighbors = NeighborManager(
            self.state, self.logger,
            lambda on_message, on_closed: create_transport(self.control_transport, bind_ip,
                                                           on_message, on_closed, self.logger))
        self.scheduler = Scheduler(self.logger)
        self.probes = ProbeService(self.state, self.neighbors, self.scheduler, self.logger, bind_ip)
        self.repair = OverlayRepair(self.state, self.neighbors, self.scheduler, self.logger,
                                    self._rebootstrap, bind_ip)
        self.routing = RoutingService(self.state, self.neighbors, self.scheduler, self.logger)
        self.data = DataPlane(self.state, self.logger, bind_ip, on_actions=self.routing.send_pending_actions)
        self.server = None              # StreamServer, se o nó for servidor (set_server)
        self.client = None              # ClientService, se o nó for cliente (set_client)
        self.window = None              # VideoWindow, se o cliente tiver janela
        self.stop_event = threading.Event()

    def set_server(self, streams):
        """Papel servidor: anuncia as streams (plano de controlo) e gera os seus pacotes (plano de dados).
        Lança VideoError se algum ficheiro de vídeo não servir (antes de anunciar o que quer que seja)."""
        server = StreamServer(self.state, self.data, self.logger, streams)
        self.routing.set_server(streams)
        self.server = server

    def set_client(self, gui):
        """Papel cliente: leitor que consome os quadros entregues ao cliente local.

        Com janela (gui=True), a janela é criada já, na thread principal: sem ecrã, o nó nem chega a
        arrancar (lança WindowError). O Tkinter e o Pillow só são importados neste caso.
        """
        self.client = ClientService(self.state, self.routing, self.data, self.logger)
        if gui:
            from ott.client_window import VideoWindow
            self.window = VideoWindow(self.node_id, self.state, self.client, self.stop_event, self.logger)

    def register(self):
        """Pede a lista de vizinhos ao bootstrapper, tentando de novo até ele responder.

        Devolve {id: ip} e guarda em control_transport o transporte de controlo indicado pelo
        bootstrapper. Termina o programa se o bootstrapper responder ERROR.
        """
        while True:
            try:
                reply = self._request_neighbors()
            except TransportError as e:
                self.logger.warning(f"bootstrapper {self.bootstrapper_ip} não respondeu ({e}); "
                                    f"nova tentativa em {config.BOOTSTRAP_RETRY_INTERVAL} s")
                time.sleep(config.BOOTSTRAP_RETRY_INTERVAL)
                continue

            if reply["type"] == control.ERROR:
                self.logger.error(f"o bootstrapper recusou o registo de {self.node_id}: {reply.get('reason')}")
                sys.exit(1)
            if reply["type"] != control.NEIGHBORS:
                self.logger.error(f"resposta inesperada do bootstrapper: {reply['type']}")
                sys.exit(1)
            transport = reply.get("transport", config.CONTROL_TRANSPORT)
            if transport not in config.CONTROL_TRANSPORTS:
                self.logger.error(f"o bootstrapper pediu um transporte de controlo desconhecido: {transport}")
                sys.exit(1)
            self.control_transport = transport
            return {n["id"]: n["ip"] for n in reply["neighbors"]}

    def _request_neighbors(self):
        """Um pedido REGISTER ao bootstrapper. Devolve a resposta; lança TransportError se falhar.

        O bootstrapper fala sempre UDP (pedido/resposta, sem canal), seja qual for o transporte de controlo.
        """
        return udp.request(self.bootstrapper_ip, config.BOOTSTRAP_PORT,
                           control.make_msg(control.REGISTER, self.node_id),
                           config.BOOTSTRAP_REQUEST_TIMEOUT, self.bind_ip)

    def _rebootstrap(self):
        """Último recurso da reparação: uma nova tentativa de arranque. Se falhar, a reparação tenta mais tarde."""
        try:
            reply = self._request_neighbors()
        except TransportError as e:
            self.logger.warning(f"bootstrapper {self.bootstrapper_ip} não respondeu ({e})")
            return
        if reply["type"] != control.NEIGHBORS:
            self.logger.warning(f"resposta inesperada do bootstrapper: {reply['type']}")
            return
        static = {n["id"]: n["ip"] for n in reply["neighbors"]}
        with self.state.lock:
            self.state.static_neighbors = static
        for neighbor_id, ip in static.items():
            self.neighbors.connect_async(neighbor_id, ip)

    def start(self):
        # 1-2. Registo no bootstrapper; a partir daqui nunca mais é contactado
        static = self.register()
        with self.state.lock:
            self.state.static_neighbors = static
        self.logger.info(f"vizinhos estáticos: {', '.join(f'{i} ({ip})' for i, ip in static.items()) or '(nenhum)'}")
        self.logger.info(f"transporte de controlo: {self.control_transport.upper()} (indicado pelo bootstrapper)")

        # 3. Probes e listener de controlo (probes primeiro: um vizinho novo tem logo quem lhe responda)
        self.probes.start()
        self.data.start()
        self.repair.start()
        self.routing.start()
        self.neighbors.start()
        if self.server is not None:
            self.server.start()
        if self.client is not None and self.window is None:
            self.client.start()         # modo sem janela: thread própria; com janela, é a janela que dá os tiques

        # 4. Primeira tentativa de ligação a todos os vizinhos estáticos
        for neighbor_id, ip in static.items():
            self.logger.info(f"a ligar a {neighbor_id} ({ip})")
            self.neighbors.connect_async(neighbor_id, ip)

        # 5. Tarefas periódicas
        self.scheduler.add_periodic("religar", config.RECONNECT_INTERVAL, self.neighbors.reconnect_static)
        self.scheduler.add_periodic("estado", config.STATE_DUMP_INTERVAL, self._dump_state)
        self.scheduler.add_periodic("snapshot", config.SNAPSHOT_INTERVAL, self._write_snapshot)
        self.scheduler.start()

    def _dump_state(self):
        self.logger.info(self.state.snapshot())
        self.logger.info(metrics_text(self.state))
        self.logger.info(candidates_text(self.state))
        self.logger.info(routes_text(self.state))
        self.logger.info(data_text(self.state, self.data))
        if self.client is not None:
            self.logger.info(self.client.qoe_text())

    def _write_snapshot(self, stopped=False):
        """Estado em logs/estado/<ID>.json para o visualizador (só disco). Uma falha não afeta o nó."""
        try:
            write_snapshot(build_snapshot(self.state, stopped=stopped, client=self.client))
        except OSError as e:
            self.logger.warning(f"não foi possível escrever o estado para o visualizador: {e}")

    def stop(self):
        self.logger.info("a terminar")
        if self.server is not None:
            self.server.stop()
        if self.client is not None:
            self.client.stop()
        self.repair.stop()
        self.scheduler.stop()
        self.neighbors.stop()
        self.probes.stop()
        self.data.stop()
        self._write_snapshot(stopped=True)      # o visualizador mostra logo o nó como parado
        self.logger.info("terminado")

    def command_loop(self):
        """Interface no terminal (thread própria)."""
        flow_commands = {"ativar": self.routing.activate_local, "desativar": self.routing.deactivate_local,
                         "ping": self.routing.start_ping}
        client_commands = {"ver", "parar", "qoe"}
        for line in sys.stdin:
            command, _, argument = line.strip().partition(" ")
            argument = argument.strip()
            if command in client_commands:
                print(self._client_command(command, argument), flush=True)
            elif command in flow_commands and argument:
                print(flow_commands[command](argument), flush=True)
            elif command == "rotas":
                print(routes_text(self.state), flush=True)
            elif command == "vizinhos":
                print(self.state.snapshot(), flush=True)
            elif command == "metricas":
                print(metrics_text(self.state), flush=True)
            elif command == "candidatos":
                print(candidates_text(self.state), flush=True)
            elif command == "dados":
                print(data_text(self.state, self.data), flush=True)
            elif command == "sair":
                self.stop_event.set()
                return
            elif command:
                print("comandos: vizinhos | metricas | candidatos | rotas | ativar <fluxo> | "
                      "desativar <fluxo> | ping <fluxo> | dados | sair"
                      + (" | ver [<fluxo>] | parar | qoe" if self.client is not None else ""), flush=True)
        # stdin fechado (ex.: nó lançado em segundo plano no CORE): o nó continua a correr

    def _client_command(self, command, argument):
        """Comandos do leitor: "ver" (lista), "ver <fluxo>", "parar" e "qoe"."""
        if self.client is None:
            return "este nó não é cliente (arrancar com --client)"
        if command == "ver":
            return self.client.watch(argument) if argument else self.client.streams_text()
        if command == "parar":
            return self.client.stop_watching()
        return self.client.qoe_text()

    def run(self):
        try:
            self.start()
            threading.Thread(target=self.command_loop, name="stdin", daemon=True).start()
            if self.window is not None:
                # Durante o mainloop do Tkinter um KeyboardInterrupt ficaria preso nos callbacks da janela:
                # o Ctrl+C passa a só pedir a paragem, e a janela fecha-se no tique seguinte
                signal.signal(signal.SIGINT, lambda _signum, _frame: self.stop_event.set())
                self.window.run()       # thread principal (incoerência 6 resolvida)
            else:
                self.stop_event.wait()
        except KeyboardInterrupt:
            pass  # Ctrl+C a qualquer momento (também durante o registo) termina de forma limpa
        finally:
            self.stop()


def parse_streams(text):
    """Lê a opção --streams ("filmeA=videos/a.Mjpeg,filmeB=videos/b.Mjpeg") para {nome: ficheiro}.

    Lança ValueError se estiver vazia ou mal formada: nome ou ficheiro vazios, nome com "/"
    (o nome do fluxo é "servidor/stream") ou nomes repetidos.
    """
    streams = {}
    for item in text.split(","):
        name, sep, path = (part.strip() for part in item.partition("="))
        if not sep or not name or not path:
            raise ValueError(f"stream mal formada: {item.strip()!r} (esperado nome=ficheiro)")
        if FLOW_SEPARATOR in name:
            raise ValueError(f"nome de stream com '{FLOW_SEPARATOR}': {name}")
        if name in streams:
            raise ValueError(f"stream repetida: {name}")
        streams[name] = path
    return streams


def main():
    parser = argparse.ArgumentParser(description="Nó do overlay OTT")
    parser.add_argument("id", help="ID do nó (ex.: O1)")
    parser.add_argument("bootstrapper", help="IP do bootstrapper")
    parser.add_argument("--bind", default=config.ANY_IP, help="IP local a usar (por omissão 0.0.0.0)")
    parser.add_argument("--server", action="store_true", help="papel servidor: anuncia as streams de --streams")
    parser.add_argument("--streams", default="", help="streams do servidor: nome=ficheiro.Mjpeg,... (obrigatório com --server)")
    parser.add_argument("--client", action="store_true", help="papel cliente: leitor de vídeo (comando \"ver <fluxo>\")")
    parser.add_argument("--no-gui", action="store_true",
                        help="com --client: sem janela, só recebe os quadros e mede a QoE (testes no CORE)")
    parser.add_argument("--cost-mode", choices=config.COST_MODES, default=config.COST_MODE,
                        help="função de custo dos links (por omissão full); latency/hops só para comparar nos testes")
    args = parser.parse_args()
    config.COST_MODE = args.cost_mode
    streams = None
    if args.no_gui and not args.client:
        parser.error("--no-gui só se usa com --client")
    if args.server != bool(args.streams):
        parser.error("--server e --streams usam-se sempre juntos")
    if args.server:
        try:
            streams = parse_streams(args.streams)
        except ValueError as e:
            parser.error(f"--streams: {e}")

    # Um processo lançado em background por um script (cmd &) começa com o SIGINT ignorado:
    # repor o comportamento normal (KeyboardInterrupt) para Ctrl+C e kill -INT terminarem de
    # forma limpa. SIGTERM fica com o comportamento por omissão (morte imediata, sem LEAVE),
    # que é o que se usa nos testes para simular a falha de um nó.
    signal.signal(signal.SIGINT, signal.default_int_handler)

    node = Node(args.id, args.bootstrapper, args.bind)
    node.logger.info(f"função de custo dos links: {config.COST_MODE}")
    if streams is not None:
        try:
            node.set_server(streams)
        except VideoError as e:
            parser.error(f"--streams: {e}")
    if args.client:
        try:
            node.set_client(gui=not args.no_gui)
        except ImportError as e:
            parser.error(f"--client: falta uma biblioteca da janela ({e}); instalar o Pillow ou usar --no-gui")
        except WindowError as e:
            parser.error(f"--client: {e}. Sem ecrã: usar --client --no-gui, ou definir DISPLAY "
                         "(no CORE: xhost +local:root na VM e DISPLAY=:0 no nó)")
    node.run()


if __name__ == "__main__":
    main()
