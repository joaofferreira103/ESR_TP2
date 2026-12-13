#import "../template.typ": todo

// Cerca de 2 páginas. Fonte: secção técnica do decisoesTP.txt, ott/protocol/, ott/transport/udp.py.
= Especificação dos protocolos <sec:protocolos>

Todo o tráfego usa UDP, em quatro portas: _bootstrapper_ (4999), controlo (5000), dados (5001) e
_probes_ (5002). Nos dados, um quadro atrasado é inútil e não se quer bloqueio no início da fila. Os
_probes_ medem a perda tal como os dados a sentem, que em TCP ficaria escondida pelas retransmissões. O
controlo precisa das garantias do TCP, que implementámos sobre UDP (@sec:udp); o TCP continua disponível,
escolhido no _bootstrapper_ para a rede nunca misturar os dois.

== Formato das mensagens <sec:mensagens>

As mensagens de controlo são JSON em UTF-8 com os campos comuns versão, tipo e ID do emissor, que
permitem acrescentar tipos sem quebrar os nós existentes; o JSON é legível nos _logs_ e no Wireshark, e o
tamanho não importa no controlo. A @tab:mensagens lista as mensagens. As do _bootstrapper_ e os _probes_
vão num datagrama simples; as restantes no canal fiável da @sec:udp, num segmento com um cabeçalho de
14 bytes: versão e tipo (`DATA`, `ACK`, `CLOSE` ou `KEEPALIVE`), 8 bits cada, e identificador do canal,
número de sequência e ACK cumulativo, 32 bits cada.

#figure(
  table(
    columns: (3.3cm, 1fr),
    align: left,
    table.hline(),
    table.header([*Mensagem*], [*Campos e função*]),
    table.hline(stroke: 0.5pt),
    [`REGISTER`], [Registo no _bootstrapper_, repetido a cada 0,5 s até haver resposta.],
    [`NEIGHBORS`], [`neighbors, transport`: vizinhos `{id, ip}` e transporte a usar (ou `ERROR`).],
    [`HELLO`], [`dynamic?`: pedido de ligação; `dynamic` marca uma aresta de reparação.],
    [`HELLO_ACK`/`_REJECT`], [Aceitação, ou recusa (`reason`): cheio ou ligação repetida.],
    [`HELLO_CONFIRM`, `LEAVE`], [Terceiro passo do _handshake_; saída do nó ou fecho de uma aresta dinâmica.],
    [`NEIGHBOR_LIST`], [`neighbors`: vizinhos do emissor `{id, ip, degree}`, a cada 5 s e quando mudam.],
    [`ANNOUNCE`], [`server, epoch, seq, streams`: anúncio; por _stream_ `{cost, hops, active, via}`.],
    [`ACTIVATE`, `DEACTIVATE`], [`flow`: pedir ou renovar um fluxo à Origem (um salto); largá-lo.],
    [`PING`], [`server, flow, ping_id, ttl, path`: teste de percursos pelos Destinos.],
    [`PROBE`, `_REPLY`, `_PAIR`], [`seq, ts`: RTT, perda e sinal de vida; o par (1200 bytes), para o _packet pair_.],
    table.hline(),
  ),
  caption: [Mensagens de controlo.],
) <tab:mensagens>

Os dados têm um cabeçalho binário (@fig:dados) seguido de um quadro JPEG inteiro. O número de sequência
e o _timestamp_ substituem o cabeçalho RTP do código do livro. O emissor é o vizinho imediato, reescrito
em cada salto, e serve à verificação RPF: o IP de origem não serve, porque no CORE pode ser o de outra
interface do mesmo nó. O fluxo vai por extenso, o que dispensa um mapeamento partilhado entre nós.

#figure(
  table(
    columns: (1fr, 1fr, 1fr, 2fr, 3fr, 1fr, 1.6fr, 1fr, 1.6fr),
    align: center,
    stroke: 0.5pt,
    inset: 3pt,
    [vers.], [tipo], [TTL], [seq], [_timestamp_ (ms)], [len], [emissor], [len], [fluxo],
    [8], [8], [8], [32], [64], [8], [var.], [8], [var.],
  ),
  kind: image,
  caption: [Cabeçalho dos pacotes de dados (tamanhos em bits).],
) <fig:dados>

== Interações <sec:interacoes>

A @fig:sequencia mostra as interações principais. Um nó que arranca (a) regista-se, liga-se aos vizinhos
e recebe deles logo o último anúncio de cada servidor, ficando com rotas em milissegundos. Os anúncios
(b) descem pela rede com o custo acumulado. O pedido de um cliente (c) sobe pela Origem de cada nó até ao
servidor ou ao primeiro nó já ativo. Os dados (d) descem pelos Destinos, e cada nó renova o seu pedido a
cada 2 s. O PING (Etapa 3 do enunciado) é gerado pelo servidor, segue os Destinos com RPF e TTL, fica
registado no _log_ de cada nó e acumula o caminho, por exemplo `O1 > O3 > O5 > O9`.

#figure(
  image("../imagens/sequencia.svg", width: 68%),
  caption: [Interações: (a) arranque de um nó, (b) anúncio, (c) ativação de um fluxo, (d) dados (a
  tracejado) e renovação.],
) <fig:sequencia>

== Transporte de controlo em UDP fiável <sec:udp>

Perder um pacote de vídeo perde um quadro; perder uma mensagem de controlo pode deixar a rede num estado
errado (um `ACTIVATE` perdido deixa um cliente sem vídeo). O canal de controlo garante por isso entrega,
ordem e ausência de duplicados. Cada `DATA` tem um número de sequência por canal e sentido e é confirmado
com um ACK seletivo, que leva também o cumulativo. Sem ACK, a mensagem é retransmitida quando expira o
RTO, calculado como no TCP @rfc6298 ($"SRTT" + 4 dot "RTTVAR"$, entre 0,1 e 2 s, medido só em mensagens
não retransmitidas e duplicado a cada retransmissão; o valor duplicado fica até haver uma medição válida,
senão, com um RTT acima do RTO, todas as mensagens eram retransmitidas e o RTO nunca subia). A janela é de 32 mensagens; o recetor guarda
as que chegam fora de ordem e entrega-as por ordem. Como no TCP, cada canal tem o seu _socket_: o `HELLO`
chega à porta 5000 e o vizinho responde de um _socket_ novo, "ligado" a quem iniciou, e um identificador
de canal aleatório descarta restos de canais antigos. `CLOSE` equivale ao FIN, e ao fim de 8
retransmissões sem ACK (cerca de 10 s) o canal falha. Um `KEEPALIVE` a cada 200 ms sem tráfego faz o ICMP
de um vizinho morto chegar logo ao _socket_ ligado: um _crash_ é detetado em cerca de 15 ms. Não há
controlo de congestionamento, porque o tráfego de controlo é pequeno. Como o resto do código só conhecia
uma interface abstrata de transporte, esta camada substituiu o TCP sem mexer em vizinhos, rotas ou dados.
