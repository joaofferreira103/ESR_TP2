"""Bootstrapper: lê a topologia de um ficheiro JSON e responde a REGISTER com a lista de vizinhos.

Uso: python3 -m ott.bootstrapper <ficheiro_topologia.json> [--bind <ip>] [--transport udp|tcp]

O bootstrapper é apenas o ponto de encontro inicial: um nó novo não sabe onde estão os
outros e pergunta-lhe a quem se deve ligar. Depois de receber a resposta, o nó nunca
mais fala com ele. Por isso o bootstrapper:
- não guarda estado sobre os nós (não sabe quem está vivo nem quem já se registou);
- não calcula rotas, não deteta falhas e não reconstrói a rede.
Tudo isso é distribuído entre os nós. Cada pedido é um datagrama UDP tratado de forma
independente: REGISTER -> NEIGHBORS (ou ERROR). Um REGISTER repetido (resposta perdida) recebe a
mesma resposta.

O bootstrapper também diz aos nós que transporte usar no controlo entre vizinhos (campo
"transport" do NEIGHBORS: "udp" por omissão, ou "tcp" com --transport tcp). Assim o transporte é
escolhido num único sítio e a rede nunca fica com nós a falar transportes diferentes.
"""

import argparse
import ipaddress
import json
import signal

from ott import config
from ott.log import get_logger
from ott.protocol import control
from ott.transport.udp import RequestServer

# Valor do campo src nas mensagens enviadas pelo bootstrapper
BOOTSTRAPPER_ID = "bootstrapper"


class TopologyError(Exception):
    """Ficheiro de topologia inválido."""


def load_topology(path, logger):
    """Lê e valida o ficheiro de topologia. Devolve o dicionário nodes: id -> {"ip", "neighbors"}."""
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        raise TopologyError(f"não foi possível ler {path}: {e}") from e

    nodes = data.get("nodes") if isinstance(data, dict) else None
    if not isinstance(nodes, dict) or not nodes:
        raise TopologyError("o ficheiro tem de ter um objeto 'nodes' não vazio")

    for node_id, info in nodes.items():
        if not isinstance(info, dict) or "ip" not in info or "neighbors" not in info:
            raise TopologyError(f"{node_id}: faltam os campos 'ip' e/ou 'neighbors'")
        try:
            ipaddress.ip_address(info["ip"])
        except ValueError as e:
            raise TopologyError(f"{node_id}: IP inválido '{info['ip']}'") from e
        if not isinstance(info["neighbors"], list):
            raise TopologyError(f"{node_id}: 'neighbors' tem de ser uma lista")
        for neighbor_id in info["neighbors"]:
            if neighbor_id == node_id:
                raise TopologyError(f"{node_id}: um nó não pode ser vizinho de si próprio")
            if neighbor_id not in nodes:
                raise TopologyError(f"{node_id}: vizinho desconhecido '{neighbor_id}'")

    # Assimetria não é um erro (o HELLO cria a ligação nos dois sentidos), mas é provavelmente engano
    for node_id, info in nodes.items():
        for neighbor_id in info["neighbors"]:
            if node_id not in nodes[neighbor_id]["neighbors"]:
                logger.warning(f"vizinhança não simétrica: {node_id} -> {neighbor_id}, "
                               f"mas {neighbor_id} não tem {node_id}")
    return nodes


class Bootstrapper:
    def __init__(self, nodes, logger, bind=config.ANY_IP, port=config.BOOTSTRAP_PORT,
                 transport=config.CONTROL_TRANSPORT):
        if transport not in config.CONTROL_TRANSPORTS:
            raise ValueError(f"transporte de controlo desconhecido: {transport}")
        self.nodes = nodes
        self.logger = logger
        self.transport = transport
        self._server = RequestServer(bind, port, self._handle, logger)
        # Porta real (útil quando port=0, nos testes)
        self.port = self._server.address[1]

    def serve_forever(self):
        self.logger.info(f"bootstrapper (UDP) à escuta em {self._server.address[0]}:{self.port}, "
                         f"{len(self.nodes)} nós na topologia, controlo entre vizinhos em {self.transport.upper()}")
        self._server.serve_forever()

    def stop(self):
        self._server.stop()

    def _handle(self, msg, ip):
        """Trata um pedido: REGISTER -> NEIGHBORS | ERROR."""
        reply = self._reply_to(msg)
        if reply["type"] == control.NEIGHBORS:
            names = ", ".join(n["id"] for n in reply["neighbors"]) or "(nenhum)"
            self.logger.info(f"REGISTER de {msg['src']} ({ip}) -> NEIGHBORS [{names}]")
        else:
            self.logger.warning(f"{msg['type']} de {msg['src']} ({ip}) -> ERROR {reply['reason']}")
        return reply

    def _reply_to(self, msg):
        if msg["type"] != control.REGISTER:
            return control.make_msg(control.ERROR, BOOTSTRAPPER_ID, reason="expected REGISTER")
        node = self.nodes.get(msg["src"])
        if node is None:
            return control.make_msg(control.ERROR, BOOTSTRAPPER_ID, reason="unknown node")
        neighbors = [{"id": n, "ip": self.nodes[n]["ip"]} for n in node["neighbors"]]
        return control.make_msg(control.NEIGHBORS, BOOTSTRAPPER_ID, neighbors=neighbors, transport=self.transport)


def main():
    parser = argparse.ArgumentParser(description="Bootstrapper do overlay OTT")
    parser.add_argument("topology", help="ficheiro JSON com a topologia")
    parser.add_argument("--bind", default=config.ANY_IP, help="IP onde escutar (por omissão 0.0.0.0)")
    parser.add_argument("--transport", choices=config.CONTROL_TRANSPORTS, default=config.CONTROL_TRANSPORT,
                        help=f"transporte de controlo entre vizinhos, comunicado aos nós "
                             f"(por omissão {config.CONTROL_TRANSPORT})")
    args = parser.parse_args()

    # Um processo lançado em background por um script (cmd &) começa com o SIGINT ignorado:
    # repor o comportamento normal (KeyboardInterrupt) para Ctrl+C e kill -INT funcionarem sempre.
    # SIGTERM (o sinal por omissão do kill) também termina de forma limpa.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, signal.default_int_handler)

    logger = get_logger(BOOTSTRAPPER_ID)
    try:
        nodes = load_topology(args.topology, logger)
    except TopologyError as e:
        logger.error(f"topologia inválida: {e}")
        raise SystemExit(1)

    bootstrapper = Bootstrapper(nodes, logger, bind=args.bind, transport=args.transport)
    try:
        bootstrapper.serve_forever()
    except KeyboardInterrupt:
        logger.info("bootstrapper terminado")
        bootstrapper.stop()


if __name__ == "__main__":
    main()
