#import "../template.typ": todo

// Cerca de 1,5 páginas. Fonte: README.md, ott/, ott/config.py.
= Implementação <sec:implementacao>

*Linguagem e organização.* O protótipo está escrito em Python 3, só com a biblioteca padrão (a janela do
cliente usa Tkinter e Pillow, como o código do livro). O servidor e o cliente do livro já existiam em
Python, os contentores do CORE têm-no instalado e, ao débito do MJPEG, o desempenho não é limitação. São
cerca de 5400 linhas em 22 módulos (@tab:modulos) e 316 testes unitários. A lógica de cada parte está
separada do serviço que a liga à rede: `RoutingTable`, por exemplo, aplica as regras das rotas e da
árvore sem _sockets_ e com o relógio passado como argumento, o que permite testar vários nós em memória.

#figure(
  table(
    columns: (auto, 1fr),
    align: left,
    table.hline(),
    table.header([*Módulos*], [*Responsabilidade*]),
    table.hline(stroke: 0.5pt),
    [`bootstrapper`, `node`], [Registo dos nós; arranque, comandos e ligação entre os serviços.],
    [`transport/`, `protocol/`], [Canal de controlo UDP fiável (ou TCP); codificação das mensagens.],
    [`neighbors`, `repair`], [_Handshake_, estado dos vizinhos, _gossip_ e reparação.],
    [`metrics`, `cost`], [_Probes_, SRTT, RTTVAR, perda, _packet pair_ e função de custo.],
    [`routing`, `forwarding`], [Anúncios, árvore, histerese, _make-before-break_, PING; RPF e replicação.],
    [`server`, `client`], [Envio dos quadros; _buffer_, reprodução, janela e QoE.],
    [`snapshot`, `viewer`], [Estado do nó em JSON local; visualizador no _browser_.],
    table.hline(),
  ),
  caption: [Módulos principais do pacote `ott`.],
) <tab:modulos>

*Concorrência.* Cada nó usa _threads_: uma recebe os `HELLO`; por vizinho, uma lê, outra escreve a
partir de uma fila própria (com as retransmissões e os `KEEPALIVE`) e outra entrega as mensagens por
ordem; uma reencaminha os dados, uma trata dos _probes_ e uma de temporizadores trata dos anúncios,
renovações e expirações. Como só uma _thread_ escreve no _socket_ de cada vizinho, um vizinho lento não
bloqueia o nó. O estado partilhado tem um único _lock_ global, mantido só enquanto se leem ou alteram as
tabelas, e nunca se faz I/O de rede com ele: a tabela de rotas deixa as mensagens a enviar numa caixa de
saída, que o serviço esvazia depois de largar o _lock_.

*Servidor e cliente.* O servidor parte do código do livro @kurose2025: lê os ficheiros MJPEG no arranque
e envia um quadro de cada fluxo com Destinos a cada 50 ms (20 quadros/s). As quatro _streams_ de teste
foram geradas a partir do `movie.Mjpeg` do livro, com uma transformação visual e o nome escrito no canto.
Cada quadro tem cerca de 9 KB, cerca de 1,5 Mbit/s por fluxo. O cliente tem um _buffer_ de 5 quadros
(250 ms), que absorve o _jitter_ e as mudanças de rota; acima de 10 quadros (uma rajada) descarta os mais
antigos, para o atraso não crescer. Um quadro que chega depois do seguinte é descartado: os quadros MJPEG
são independentes e perder um não afeta os outros. Um número de sequência mais de 100 abaixo do último
indica um servidor reiniciado. O cliente regista perda, _jitter_ (como no RTP @rfc3550), tempo até ao
primeiro quadro, interrupções e quadros congelados, atrasados e saltados, e pode correr sem janela.

*Parâmetros.* Estão todos em `config.py`; a @tab:parametros mostra os principais.

#figure(
  table(
    columns: (auto, auto, 1fr),
    align: (left, left, left),
    table.hline(),
    table.header([*Parâmetro*], [*Valor*], [*Justificação*]),
    table.hline(stroke: 0.5pt),
    [_Probes_ / sem sinal de vida], [0,2 s / 3 s], [Tolera a perda configurada nos testes.],
    [Anúncios / expiração], [2 s / 6 s], [Tolera a perda de dois anúncios.],
    [Renovação / expiração dos Destinos], [2 s / 6 s], [Igual aos anúncios.],
    [Histerese], [20 % e 2 ms], [Sem trocas por ruído quando o RTT é quase zero.],
    [Janela de estabilização], [0,2 s], [Tempo para chegar a melhor cópia.],
    [_Make-before-break_], [2 s], [Largar a Origem antiga se a nova não mandar dados.],
    [$X_"max"$ / TTL], [4 / 16], [Vagas para reparações / maior que o diâmetro.],
    [$alpha$, $beta$; janela da perda], [0,125, 0,25; 100], [Os pesos do TCP; cerca de 20 s de _probes_.],
    [_Buffer_ do cliente], [5 / 10 quadros], [250 ms de atraso; corte das rajadas.],
    table.hline(),
  ),
  caption: [Parâmetros principais.],
) <tab:parametros>

*Ferramentas.* O _script_ `core.sh` arranca o _bootstrapper_ e todos os nós de uma configuração no CORE,
permite parar, matar (`kill -9`) e congelar (`kill -STOP`) nós e envia-lhes comandos (`vizinhos`,
`metricas`, `rotas`, `dados`, `qoe`, `ver`, `ping`). O visualizador (@fig:visualizador) mostra no
_browser_ a _overlay_, as árvores, as métricas e o _buffer_ de cada cliente em tempo real, a partir de um
ficheiro JSON que cada nó escreve localmente a cada segundo, sem tráfego na rede.

#figure(
  todo[captura do visualizador com a árvore de um fluxo e o gráfico do _buffer_ de um cliente
  (`imagens/visualizador.png`).],
  kind: image,
  caption: [Visualizador do estado da rede.],
) <fig:visualizador>
