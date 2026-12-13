#import "../template.typ": todo

// Cerca de 1,5 páginas. Fonte: README.md, ott/, ott/config.py.
= Implementação <sec:implementacao>

*Linguagem e organização.* O protótipo está escrito em Python 3, só com a biblioteca padrão (a janela do
cliente usa Tkinter e Pillow, como o código do livro). O servidor e o cliente do livro já existiam em
Python, os contentores do CORE têm-no instalado e, ao débito do MJPEG, o desempenho não é limitação. São
cerca de 5600 linhas em 22 módulos e 341 testes unitários: `bootstrapper` e `node` (registo, arranque e
comandos), `transport` e `protocol` (canal de controlo e mensagens), `neighbors` e `repair` (vizinhos,
_gossip_ e reparação), `metrics` e `cost` (_probes_ e custo), `routing` e `forwarding` (anúncios, árvore,
RPF e replicação), `server` e `client` (vídeo e QoE) e `snapshot` e `viewer` (visualizador). A lógica de
cada parte está separada do serviço que a liga à rede: `RoutingTable`, por exemplo, aplica as regras das
rotas e da árvore sem _sockets_ e com o relógio passado como argumento, o que permite testar vários nós
em memória.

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
(250 ms); acima de 10 (uma rajada) descarta os mais antigos, para o atraso não crescer. Um quadro que
chega depois do seguinte é descartado: os quadros MJPEG são independentes. O cliente regista perda, _jitter_ (como no RTP @rfc3550), tempo até ao
primeiro quadro, interrupções e quadros congelados, atrasados e saltados, e pode correr sem janela.

*Parâmetros.* Estão todos em `config.py`; os principais e a sua justificação aparecem na
@sec:arquitetura, e a lista completa em `decisoesTP.txt`.

*Ferramentas.* O _script_ `core.sh` arranca o _bootstrapper_ e todos os nós de uma configuração no CORE,
permite parar, matar (`kill -9`) e congelar (`kill -STOP`) nós e envia-lhes comandos (`vizinhos`,
`metricas`, `rotas`, `dados`, `qoe`, `ver`, `ping`). O visualizador (@fig:visualizador) mostra no
_browser_ a _overlay_, as árvores, as métricas e o _buffer_ de cada cliente em tempo real, a partir de um
ficheiro JSON que cada nó escreve localmente a cada segundo, sem tráfego na rede.

#figure(
  image("../imagens/visualizador.png", width: 92%),
  caption: [Visualizador depois do _crash_ do O3: árvore de `O1/filmeA` (setas azuis) por O2 e O4 até
  aos três clientes, e o _buffer_ do O7 nos últimos 60 s, sempre a reproduzir.],
) <fig:visualizador>
