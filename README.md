# ESR TP2 — Serviço OTT

Rede overlay multicast na camada de aplicação para streaming de vídeo MJPEG sobre o emulador CORE.

## Ficheiro de topologia

O bootstrapper (`python3 -m ott.bootstrapper <ficheiro.json> [--bind <ip>]`) lê a topologia de um ficheiro JSON:

```json
{
  "nodes": {
    "O1": {"ip": "10.0.0.1", "neighbors": ["O2"]},
    "O2": {"ip": "10.0.1.2", "neighbors": ["O1", "O3"]},
    "O3": {"ip": "10.0.2.3", "neighbors": ["O2"]}
  }
}
```

- Cada chave de `nodes` é o ID do nó (o mesmo que se passa a `ott.node`).
- `ip`: o IP que os vizinhos usam para se ligarem a esse nó.
- `neighbors`: IDs dos vizinhos que o bootstrapper devolve a esse nó no REGISTER. Todos têm de existir no ficheiro; a relação deve ser simétrica (o bootstrapper avisa se não for).

Ficheiros em `configs/`: `local_*.json` para testes numa só máquina (IPs 127.0.0.11, 127.0.0.12, ...) e `core_*.json` para o CORE (substituir os `<IP_On>` pelos IPs reais; o bootstrapper recusa arrancar com IPs inválidos).

## Como correr localmente

Numa só máquina, cada nó usa o seu IP de loopback (127.0.0.11, 127.0.0.12, ...) e o bootstrapper 127.0.0.1:

```bash
scripts/run_local.sh configs/local_cenario2.json              # bootstrapper + todos os nós, em background
scripts/run_local.sh configs/local_cenario2.json --reverse --boot-last   # nós por ordem inversa, bootstrapper no fim
scripts/run_local.sh configs/local_cenario2.json --tcp       # controlo entre vizinhos em TCP (por omissão UDP)

echo vizinhos > logs/O3.cmd     # o estado de O3 aparece em logs/O3.out
echo metricas > logs/O3.cmd     # SRTT, RTTVAR, perda, amostras, capacidade e custo por vizinho
echo candidatos > logs/O3.cmd   # candidatos de reparação (vizinhos dos vizinhos)
echo sair > logs/O3.cmd         # terminação limpa de O3 (envia LEAVE)
kill -9 $(cat logs/O3.pid)      # simular a falha (crash) de O3
scripts/start_node.sh configs/local_cenario2.json O3          # voltar a arrancar O3

scripts/stop_local.sh           # termina tudo (ou: scripts/stop_local.sh O3 O4)
```

Em `logs/`: `<ID>.log` é o log do nó; `<ID>.out` é a saída do processo (inclui a resposta a `vizinhos` e eventuais tracebacks); `<ID>.cmd` é um FIFO ligado ao stdin do nó.

## Como correr no CORE

1. Abrir no CORE a topologia do cenário, guardada em `topologias/` (ex.: `topologias/cenario2.imn`). A topologia tem de ter um **host dedicado ao bootstrapper**, afastado do overlay. Esse host não é um nó overlay: não entra em `configs/core_cenarioN.json` e não corre `ott.node`.
2. Confirmar que os IPs em `configs/core_cenarioN.json` correspondem aos dos hosts escolhidos para cada nó overlay (substituir os `<IP_On>`; usar o IP da interface pela qual os vizinhos chegam ao host).
3. Iniciar a emulação (botão verde "Start the session").
4. Abrir um terminal em cada host overlay (duplo clique no host) e, em todos, ir para a pasta do projeto: `cd <caminho>/ESR_TP2` (os hosts do CORE veem o sistema de ficheiros da máquina).
5. No host dedicado ao bootstrapper:
   ```bash
   python3 -m ott.bootstrapper configs/core_cenario2.json
   ```
6. Em cada host overlay, com o seu ID (a ordem não importa; um nó arrancado antes do bootstrapper tenta de novo a cada 2 s):
   ```bash
   python3 -m ott.node O1 <IP_do_bootstrapper> --server
   python3 -m ott.node O2 <IP_do_bootstrapper>
   python3 -m ott.node O5 <IP_do_bootstrapper> --client
   ```
   No CORE não é preciso `--bind` (cada host tem os seus IPs). No terminal do nó: `vizinhos` mostra o estado, `metricas` mostra SRTT, RTTVAR, perda, amostras, capacidade e custo por vizinho, `candidatos` mostra os candidatos de reparação, `sair` (ou Ctrl+C) termina.
7. Os logs ficam em `logs/<ID>.log` na pasta do projeto.

### Arranque automático no CORE (`scripts/core.sh`)

Com a sessão do CORE já arrancada (botão verde), num terminal **normal da VM** (não é preciso abrir o terminal de cada nó). Topologia: `topologias/topologia_ott.xml`; overlay: `configs/core_ott.json` (cada nó tem `core_node`, o nó do CORE onde corre, e opcionalmente `args`, ex.: `["--server"]`).

```bash
sudo scripts/core.sh start              # espera pelo OSPF, arranca o bootstrapper (n25) e todos os nós
sudo scripts/core.sh status
sudo scripts/core.sh cmd O3 vizinhos    # também: metricas, candidatos, sair
sudo scripts/core.sh freeze O6          # kill -STOP (falha silenciosa); unfreeze O6 para retomar
sudo scripts/core.sh crash O6           # kill -9; sudo scripts/core.sh start O6 para voltar a arrancar
sudo scripts/core.sh stop               # termina tudo (ou: stop O3 O4)
sudo COST_MODE=latency scripts/core.sh start   # função de custo só de latência (full|latency|hops), para comparar
sudo scripts/core.sh trafego O3 O5 9.5 60     # tráfego cruzado UDP do O3 para o O5 (medição passiva da largura de banda, teste B2)
```

Topologias: `topologias/topologia_ott.xml` (sem limites) e `topologias/topologia_ott_bw.xml` (igual, mas o link n5–n9, O3–O5, a 1 Mbps, para testar a largura de banda no custo). Testes da Fase 6: `docs/testes_fase6.md`.

## Testes à mão no CORE

Configurar um link de cada vez (duplo clique no link) e ler o resultado com `metricas` no nó da ponta do link. Os valores "Medido" vêm de um *network namespace* com `tc` em `lo`, onde cada pacote passa pelo limite nos dois sentidos; ainda não foram confirmados no CORE. Contexto em `docs/fase2.md`.

| # | Configurar | Resultado esperado | Medido | Atenção |
|---|---|---|---|---|
| 1 | 20 ms de atraso num link | SRTT desse link sobe cerca de 40 ms em poucos segundos; o custo sobe cerca de 20 ms | SRTT 40,4 ms, custo 21,4 ms | Se o atraso só se aplicar a um sentido, o SRTT sobe só 20 ms |
| 2 | Jitter num link | RTTVAR sobe | Com 5 ms de jitter: RTTVAR de 3 a 4 ms | A capacidade estimada pode descer para valores falsos (1,3 a 1,9 Mbit/s) ou ficar sem estimativa. Com 20 ms de atraso e 5 ms de jitter, o custo foi de 37 ms, dos quais cerca de 10 ms vêm dessa capacidade falsa |
| 3 | 10% de perda | Perda de cerca de 0,1 se a perda só se aplicar a um sentido, ou de cerca de 0,19 se se aplicar aos dois (1 − 0,9²), ao fim de cerca de 13 s (10 s de janela + 3 s até um probe contar como perdido) | 12% a 19%, cerca de 19% acumulado; custo de 20,5 ms com 19% de perda | A janela de 50 probes oscila cerca de 5 pontos. O custo sobe 1 ms por cada 1% de perda, mesmo com atraso quase nulo |
| 4 | Limitar um link a 1 Mbps | Capacidade cerca de 1 Mbps (esperar até 45 s pelas 9 estimativas) e custo sobe cerca de 20 ms | `netem`: 1,0 Mbit/s, custo 31 ms. `tbf` com burst de 3000 bytes: 1,0 Mbit/s e custo 22 ms, mas numa corrida 202 Mbit/s | Se a capacidade sair muito alta, o limitador deixou passar o par numa rajada: ver `tc qdisc show` no nó |
| 5 | Matar um nó | Com `kill -9` ou `sair`: os vizinhos detetam de imediato, porque chega um ICMP "porta inacessível" (UDP; no TCP, a ligação fecha) ou um LEAVE. Sem resposta do kernel (link cortado ou `kill -STOP`): detetam em cerca de 3 s, com o motivo "sem resposta aos probes" | `kill -9`: 4 ms. `kill -STOP`: 3,05 s | Para testar os 3 s, usar `kill -STOP` ou cortar o link, não `kill -9` |
| 6 | Isolar um nó: matar todos os seus vizinhos | O nó mede os candidatos e liga-se ao melhor; `vizinhos` mostra um vizinho "dinâmico". Os outros nós que perderam vizinhos, mas não ficaram isolados, não criam arestas ("sem aresta nova" no log) | 3 ms; 500 ms com um candidato morto | Sem candidatos (o único vizinho não tinha outros vizinhos), o nó volta ao bootstrapper |

Para ver a reparação no log: `grep -E "isolado|reparação|sem aresta nova" logs/<ID>.log`

## Estado da Fase 2

Testada com `python3 -m unittest discover -s tests`, com o cenário 2 em local e no CORE (T1 a T10, 2026-11-16/17). Explicação completa em `docs/fase2.md`; resultados em `docs/resultados_testes_core.md`; erros em `docs/erros_testes.md`.

**Resultados no CORE:** o arranque, as métricas de atraso e de largura de banda, a deteção de falhas (LEAVE cerca de 2 ms, crash cerca de 1 ms, falha silenciosa cerca de 3 s) e a reparação de um nó isolado (cerca de 6 ms) funcionam.

**Erros corrigidos** no ramo `correcoes-fase2` (detalhes em `docs/erros_testes.md`). Testados com os testes automáticos e em local; **ainda não repetidos no CORE**.

| Erro | Problema | Correção | Commit |
|---|---|---|---|
| 1 | A reparação podia criar uma ilha desligada | Grau dos vizinhos no gossip; candidatos de grau <= 1 de vizinhos mortos ficam para o fim | `590e68d`, `5188e6a` |
| 3 | As arestas dinâmicas ocupavam as vagas dos vizinhos estáticos | Quem criou a aresta fecha-a quando um estático volta; um nó cheio cede-a a um estático | `d7bb43d` |
| 2 | Tempestade de ligações quando um nó parado volta | Handshake em 3 passos (`HELLO_CONFIRM`); `listen()` com backlog 8 | `d54c608` |
| 4 | Reparação falsa cancelada sem nada no log | Consequência do erro 2; agora escreve "reparação cancelada: X voltou" | `d54c608` |
| 5 | Com jitter, o packet pair media capacidade falsa | Capacidade desconhecida se a mediana das dispersões < 2 × RTTVAR (a primeira versão, par a par, falhou no reteste R2) | `be09655` e seguinte |
| 6 | A estimativa da perda oscilava e era enviesada | Só conta probes com mais de 1 s; janela de 100 | `36a98a7` |
| 7 | O custo disparava com o RTTVAR quando a VM parava | Termo de jitter limitado a 20 ms | `9242567` |

**Erro 8** (encontrado no reteste R6): quando o O6 voltou, o O7 e o O10 fecharam as arestas dinâmicas antes de o O4 e o O5 se religarem ao O6, e {O6, O7, O10} ficaram 3,3 s numa ilha. Corrigido: a saída de um vizinho dispara logo uma nova tentativa aos vizinhos estáticos em falta. Confirmado no CORE (R6b): a ilha passou de 3,3 s para 7 ms.

Histerese na troca de rota (erros 6 e 7): feita, ver abaixo. Fica em aberto a deteção de partições pela ausência de `ANNOUNCE` (erro 1).

**Sugestão em aberto (a decidir na Fase 3):** no reteste R3, a perda acertou na média (19%), mas oscila ±4 pontos, por isso o custo de um link com perda varia entre 13 e 28 ms. Quando houver rotas, ver se a histerese chega para isto. Se não chegar, aumentar `LOSS_WINDOW` de 100 para 250 probes (cerca de 50 s, ±2,5 pontos, mas reage mais devagar) ou suavizar o custo com uma média móvel. Detalhes em `docs/erros_testes.md`, no erro 6.

O que foi feito antes destes testes:
- Probes UDP com SRTT, RTTVAR e perda por link; capacidade por packet pair; função de custo com os modos `full`, `latency` e `hops`.
- Deteção de falhas também quando o vizinho não responde de todo (3 s sem resposta aos probes).
- Gossip de vizinhos e autorreparação: só se cria uma aresta nova quando um nó fica isolado.
- Comunicação de controlo atrás de uma camada abstrata (`ott/transport/`): UDP com fiabilidade própria (`udp.py`: ACK, retransmissão, ordem, sem duplicados) por omissão, ou TCP (`tcp.py`) com `--transport tcp` no bootstrapper, que comunica a escolha aos nós.

## Árvores de distribuição (Fases 3 e 4, plano de controlo)

Detalhes e decisões em `docs/arvores.md`. Em resumo:
- ANNOUNCE por flooding (rondas epoch/seq), tabela de candidatos e escolha da Origem por fluxo; um vizinho novo recebe logo os anúncios atuais; candidatos expiram aos 6 s.
- Ativação por soft state: `ACTIVATE` sobe pelas Origens só até ao primeiro nó já ativo (é aí que os ramos se juntam), renovação de 2 em 2 s, Destinos expiram aos 6 s, `DEACTIVATE` poda o ramo.
- Rotas ativas: janela de estabilização de 200 ms e histerese de 20% e 2 ms; failover imediato quando a Origem cai ou deixa de ser válida; um Destino nunca é escolhido como Origem.
- PING pela árvore ativa, com RPF e TTL, com o caminho no log.
- Comandos no nó: `rotas`, `ativar <fluxo>`, `desativar <fluxo>`, `ping <fluxo>`. No CORE: `CONFIG=configs/core_arvores.json` (O1 servidor).

Make-before-break (Fase 6): numa troca de Origem pela histerese, a Origem antiga só é largada quando chegam dados pela nova (ou ao fim de 2 s); entretanto aceitam-se as duas e descartam-se os repetidos. O comando `rotas` mostra "a largar X (make-before-break)" durante a troca. Ver `docs/arvores.md`, secção 7.

Largura de banda passiva (Fase 6): em cada link ativo, o nó conta os quadros que chegam de cada fluxo (o servidor envia 20/s). Se chegarem menos de 80 % durante 3 s, o link está saturado: o débito recebido passa a contar como largura de banda no custo (no lugar da capacidade do packet pair, se for menor) durante 30 s, e a rota foge pela histerese. Aparece no log ("link O3 saturado: ...") e no comando `metricas` ("disponível=... (saturado)"). Teste B2 em `docs/testes_fase6.md`.

## Visualizador

Cada nó escreve o seu estado em `logs/estado/<ID>.json` de 1 em 1 s (vizinhos, métricas e custo de cada link, rotas e árvore). Só escreve em disco, por isso não acrescenta tráfego à rede. O visualizador lê esses ficheiros e desenha o grafo:
- os nós nas posições da topologia do CORE;
- o custo de cada aresta, junto ao nó que o mediu;
- a árvore ativa do fluxo escolhido (setas azuis grossas) e as Origens das rotas inativas (tracejado);
- nos clientes, o buffer de reprodução em tempo real: uma barra por baixo do nó (verde a reproduzir, laranja baixo, vermelho vazio ou a encher) e, ao clicar no nó, um gráfico dos últimos 60 s (com o mínimo e o máximo de cada segundo, para não escaparem rajadas nem esvaziamentos curtos) e a QoE. O histórico é guardado pelo visualizador; os nós só escrevem o estado atual no mesmo ficheiro JSON, por isso continua a não haver tráfego extra.

Na VM, a partir da raiz do projeto e fora dos nós do CORE:

    python3 -m ott.viewer --config configs/core_arvores.json

Depois abre-se http://localhost:8080 no browser da VM. Clicar num nó mostra as métricas por vizinho e as rotas.

## Estado da Fase 1

Funciona (testado com `python3 -m unittest discover tests` e com os cenários 1 e 2 em local):
- Bootstrapper: lê e valida a topologia, responde a REGISTER com os vizinhos (ou ERROR para nós desconhecidos) e não intervém depois do arranque.
- Arranque dos nós em qualquer ordem, incluindo antes do bootstrapper (novas tentativas de registo a cada 2 s) e antes dos vizinhos (novas tentativas de ligação a cada 5 s).
- Ligações de controlo (UDP fiável ou TCP) com HELLO / HELLO_ACK / HELLO_REJECT ("full" acima de X_MAX vizinhos, "duplicate" para ligações repetidas); ligações simultâneas resolvidas pela regra do ID menor.
- Saída limpa (`sair`, Ctrl+C) com LEAVE; falha de um nó (crash) detetada pelos vizinhos de imediato (ICMP "porta inacessível" no UDP, fecho da ligação no TCP); religação automática quando o nó volta.
- Fila de envio e thread escritora por vizinho; despacho das mensagens recebidas para handlers registados.

Fica para as fases seguintes:
- Fase 3: ANNOUNCE, tabela de candidatos e PING.
- Fase 4: ACTIVATE/DEACTIVATE, tabela de fluxos e plano de dados com RPF.
- Fase 5: papéis servidor e cliente (`--server`, `--streams`, `--client` já são aceites, mas ainda não fazem nada).
- Fase 6: failover rápido, make-before-break e largura de banda passiva. Opcionais: otimização da árvore e controlo em UDP.
- Topologias do CORE em `topologias/` e IPs reais em `configs/core_*.json`.
