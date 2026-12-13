# ESR TP2 — Serviço OTT

Rede overlay multicast na camada de aplicação para streaming de vídeo MJPEG, testada no emulador CORE.

Resumo do que está feito:
- **Overlay:** bootstrapper com ficheiro de configuração (só intervém no arranque); ligações de controlo com handshake em 3 passos; deteção de falhas (LEAVE, ICMP em ~15 ms, 3 s sem sinal de vida); autorreparação quando um nó fica isolado (arestas dinâmicas).
- **Métricas:** probes UDP a cada 200 ms; custo por link = atraso + jitter + perda + largura de banda (packet pair e medição passiva nos links ativos) + 1 ms por salto. Modos `full`, `latency` e `hops` para comparar.
- **Rotas:** flooding periódico de `ANNOUNCE` pelos servidores (rondas epoch/seq, best cost wins), tabela de candidatos, uma rota por fluxo (servidor/stream) com Origem, Destinos e Estado.
- **Árvores:** ativação por soft state (`ACTIVATE` sobe pelas Origens até ao primeiro nó ativo, renovação a cada 2 s, Destinos expiram aos 6 s, `DEACTIVATE` poda o ramo); sem clientes não há tráfego; histerese e janela de estabilização; make-before-break; failover imediato pela tabela de candidatos.
- **Dados:** UDP com cabeçalho próprio, RPF e TTL, replicação nos nós.
- **Streaming:** 2 servidores × 2 streams (`videos/filmeA..D.Mjpeg`), cliente com janela (Tkinter) ou sem janela (`--no-gui`), buffer de 5 quadros e métricas de QoE.
- **Controlo em UDP** com fiabilidade própria (ACK, retransmissão, ordem); TCP como opção.
- **Diagnóstico:** comandos em cada nó, PING pela árvore e visualizador web.

As decisões e as alternativas estão em `decisoesTP.txt` e em `docs/` (ver [Documentação](#documentação)).

## Estrutura

| Pasta | Conteúdo |
|---|---|
| `ott/` | Código: `node.py` (nó), `bootstrapper.py`, `neighbors.py` (vizinhos e handshake), `metrics.py` e `cost.py` (probes e custo), `repair.py` (autorreparação), `routing.py` (anúncios, rotas, ativação), `forwarding.py` (plano de dados), `server.py`, `client.py` e `client_window.py` (vídeo), `transport/` (controlo UDP e TCP), `protocol/` (formatos das mensagens), `viewer.py` (visualizador), `config.py` (todos os parâmetros) |
| `configs/` | Ficheiros do bootstrapper: `core_*.json` (CORE) e `local_*.json` (numa só máquina) |
| `topologias/` | Topologias do CORE: `topologia_ott.xml` (cenário 3) e `topologia_ott_bw.xml` (igual, com o link O3–O5 a 1 Mbps) |
| `scripts/` | `core.sh` (arranque e controlo no CORE), `run_local.sh`, `start_node.sh`, `stop_local.sh` (local), `gerar_videos.py`, `trafego.py` (tráfego cruzado) |
| `videos/` | `movie.Mjpeg` (do docente) e `filmeA..D.Mjpeg` (gerados a partir dele) |
| `tests/` | Testes unitários (`python3 -m unittest discover tests`) |
| `docs/` | Decisões detalhadas, procedimentos e resultados dos testes |
| `logs_testes/` | Logs dos testes feitos no CORE (ver `logs_testes/README.md`) |
| `relatorio/` | Relatório (Typst, formato LNCS) |

Requisitos: Python 3, só biblioteca padrão. A janela do cliente precisa de Tkinter e Pillow.

## Ficheiro de configuração

```json
{
  "bootstrapper": {"core_node": "n25", "ip": "10.0.24.11"},
  "nodes": {
    "O1": {"core_node": "n16", "ip": "10.0.24.10", "neighbors": ["O2", "O3"],
           "args": ["--server", "--streams", "filmeA=videos/filmeA.Mjpeg,filmeB=videos/filmeB.Mjpeg"]},
    "O7": {"core_node": "n17", "ip": "10.0.20.10", "neighbors": ["O6"], "args": ["--client", "--no-gui"]}
  }
}
```

- Cada chave de `nodes` é o ID do nó. `ip` é o IP pelo qual os vizinhos o alcançam; `neighbors` são os vizinhos que o bootstrapper lhe devolve (relação simétrica; o bootstrapper avisa se não for).
- Só para o `scripts/core.sh` e o visualizador: `core_node` (nó do CORE onde corre), `args` (opções do `ott.node`) e `bootstrapper`.
- Cada nó aceita no máximo `X_MAX = 4` vizinhos (`ott/config.py`).

Configurações:

| Ficheiro | Uso |
|---|---|
| `core_streaming.json` | Cenário 3 completo: servidores O1 (filmeA/B) e O8 (filmeC/D), clientes O7, O9, O10 sem janela |
| `core_arvores.json` | Cenário 3 com o O1 servidor (testes das árvores) |
| `core_ott.json` | Cenário 3 sem papéis (overlay e métricas, Fase 2) |
| `core_cenario1.json`, `core_cenario2.json` | Cenários 1 e 2 do enunciado: **ainda por preparar** (IPs `<IP_On>`, sem `core_node`, sem topologia do CORE) |
| `local_cenario1.json`, `local_cenario2.json` | Cenários 1 e 2 numa só máquina (IPs 127.0.0.x) |

## Como correr no CORE

1. Abrir `topologias/topologia_ott.xml` no CORE e iniciar a sessão (botão verde).
2. Num terminal normal da VM, na raiz do projeto (não é preciso abrir o terminal de cada nó):

```bash
c() { sudo CONFIG=configs/core_streaming.json bash scripts/core.sh "$@"; }

c start                    # espera pelo OSPF, arranca o bootstrapper (host dedicado) e todos os nós
c status
c cmd O7 "ver O1/filmeA"   # comandos com argumento entre aspas; a resposta vai para logs/O7.out
c cmd O5 rotas
c crash O6                 # kill -9; c start O6 para voltar a arrancar
c freeze O6                # kill -STOP (falha silenciosa); c unfreeze O6 para retomar
c trafego O3 O5 9.5 60     # tráfego cruzado UDP do O3 para o O5 (medição passiva da largura de banda)
c stop                     # termina tudo (ou: c stop O3 O4)
```

Variáveis: `COST_MODE=full|latency|hops` (função de custo de todos os nós) e `TRANSPORT=udp|tcp` (controlo entre vizinhos, comunicado pelo bootstrapper), ex.: `sudo COST_MODE=latency CONFIG=... bash scripts/core.sh start`. Usa-se `bash scripts/core.sh` porque, na pasta partilhada do VirtualBox, o script pode perder a permissão de execução.

Em `logs/`: `<ID>.log` é o log do nó e `<ID>.out` a saída do processo (respostas aos comandos e eventuais tracebacks).

Arranque manual (num terminal de cada host do CORE): `python3 -m ott.bootstrapper <config.json>` no host do bootstrapper e `python3 -m ott.node <ID> <ip_bootstrapper> [--server --streams nome=ficheiro,...] [--client [--no-gui]] [--cost-mode full|latency|hops]` nos outros.

Cliente com janela: precisa de acesso ao ecrã a partir do nó do CORE (ver o teste S11 em `docs/testes_fase5.md`).

## Como correr localmente

Numa só máquina, cada nó usa o seu IP de loopback (127.0.0.11, 127.0.0.12, ...) e o bootstrapper 127.0.0.1:

```bash
scripts/run_local.sh configs/local_cenario2.json                       # bootstrapper + todos os nós, em background
scripts/run_local.sh configs/local_cenario2.json --reverse --boot-last  # nós por ordem inversa, bootstrapper no fim
scripts/run_local.sh configs/local_cenario2.json --tcp                  # controlo em TCP

echo rotas > logs/O3.cmd        # a resposta aparece em logs/O3.out
kill -9 $(cat logs/O3.pid)      # crash de O3
scripts/start_node.sh configs/local_cenario2.json O3                    # voltar a arrancar O3
scripts/stop_local.sh           # termina tudo (ou: scripts/stop_local.sh O3 O4)
```

O `run_local.sh` arranca todos os nós sem papéis. Para um servidor ou cliente, parar esse nó e arrancá-lo com as opções, ex.:
`scripts/start_node.sh configs/local_cenario2.json O1 --server --streams filmeA=videos/filmeA.Mjpeg` e `scripts/start_node.sh configs/local_cenario2.json O5 --client --no-gui`.

## Comandos de um nó

| Comando | O que mostra / faz |
|---|---|
| `vizinhos` | Vizinhos e estado de cada um (estático ou dinâmico, up/down) |
| `metricas` | Por vizinho: SRTT, RTTVAR, perda, amostras, capacidade, largura de banda disponível e custo |
| `candidatos` | Candidatos para a autorreparação (vizinhos dos vizinhos) |
| `rotas` | Por fluxo: custo, saltos, **Origem (pai)**, **Destinos (filhos)**, estado ativa/inativa, troca make-before-break em curso; e a tabela de candidatos de cada servidor |
| `dados` | Contadores do plano de dados por fluxo: gerados, recebidos, reenviados, descartados (RPF, TTL, sem rota), repetidos, entregues, perdidos |
| `ativar <fluxo>` / `desativar <fluxo>` | Pedir / largar um fluxo neste nó, sem leitor de vídeo |
| `ping <fluxo>` | Só no servidor do fluxo: PING pela árvore ativa; cada nó regista no log o caminho acumulado |
| `ver` / `ver <fluxo>` | Só nos clientes: lista as streams anunciadas / começa a ver um fluxo (larga o anterior) |
| `parar` | Só nos clientes: larga o fluxo atual (DEACTIVATE) |
| `qoe` | Só nos clientes: perda, jitter, tempo até ao 1.º quadro, interrupções, buffer |
| `sair` | Termina o nó de forma limpa (LEAVE aos vizinhos) |

O estado completo de cada nó também é escrito no log a cada 10 s.

## Ver a árvore e as métricas

**Visualizador** (na VM, fora dos nós do CORE, a partir da raiz do projeto):

    python3 -m ott.viewer --config configs/core_streaming.json

e abrir http://localhost:8080. Usar a mesma configuração que o `core.sh`. Mostra:
- os nós nas posições da topologia do CORE (através do `core_node`) e o custo de cada aresta;
- a árvore ativa do fluxo escolhido (setas azuis, pai → Destino) e as Origens das rotas inativas (tracejado);
- nos clientes, o buffer em tempo real e, ao clicar no nó, um gráfico dos últimos 60 s, a QoE, as métricas por vizinho e as rotas.

Não acrescenta tráfego à rede: cada nó escreve o seu estado em `logs/estado/<ID>.json` a cada segundo e o visualizador lê esses ficheiros. Uma configuração sem `core_node` (ex.: os cenários 1 e 2 atuais) funciona, mas os nós aparecem num círculo e não nas posições do CORE.

**Sem visualizador:** `rotas` em cada nó (pai = Origem, filhos = Destinos), `dados` para confirmar por onde passa tráfego, `ping <fluxo>` no servidor e `grep PING logs/*.log` para o caminho.

## Testes

Automáticos (339 testes, ~1 min):

    python3 -m unittest discover tests

Testes no CORE, procedimentos e resultados:

| Documento | Testes |
|---|---|
| `docs/resultados_testes_core.md`, `docs/erros_testes.md` | Fase 2 (T1–T10): overlay, métricas, falhas, reparação; erros 1–9 e retestes |
| `docs/testes_fase5.md` | Streaming (S1–S12) |
| `docs/testes_fase6.md` | Make-before-break, failover com crash e freeze, largura de banda (B1, B2) |
| `docs/testes_pendentes.md` | Por fazer: P1 (nenhum fluxo ativo sem clientes) e P2 (derrubar o O6, que isola o O7 e o O10) |

Ainda por fazer ou registar: cenários 1 e 2 no CORE; S5, S8–S12 da Fase 5 (S11 = janela num nó do CORE); B2 da Fase 6; P1 e P2; um teste com latência grande (centenas de ms).

## Documentação

- `decisoesTP.txt`: todas as decisões de desenho, com o porquê, as alternativas e os parâmetros.
- `docs/fase2.md`: métricas, custo e autorreparação.
- `docs/arvores.md`: anúncios, rotas, ativação e make-before-break (decisões A1–A14).
- `docs/erros_testes.md`: problemas encontrados no CORE, causa e correção.
- `relatorio/`: relatório final (ver `relatorio/README.md`).
