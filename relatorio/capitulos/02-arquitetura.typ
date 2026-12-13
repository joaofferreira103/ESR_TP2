#import "../template.typ": todo

// Cerca de 3 páginas. Fonte: decisoesTP.txt, docs/arvores.md, docs/fase2.md.
= Arquitetura da solução <sec:arquitetura>

Há dois tipos de processo: o _bootstrapper_, que só intervém no arranque de cada nó, e os nós _overlay_
(`ott`), que correm em sistemas terminais da rede de suporte. Todos os nós são a mesma aplicação, que
pode ter também o papel de servidor e/ou de cliente de vídeo. A @fig:overlay mostra a _overlay_ dos
testes. Cada nó é identificado por um nome (O1, O2, ...) e não por um IP, porque no CORE um _host_ tem
várias interfaces e o mesmo nó pareceria vários.

#figure(
  image("../imagens/overlay.svg", width: 64%),
  caption: [_Overlay_ dos testes, com dois servidores e três clientes: ligações virtuais (cinzento) e
  um exemplo da árvore do fluxo `O1/filmeA` (vermelho), replicado no O5 e no O6. O _bootstrapper_ corre
  num _host_ à parte.],
) <fig:overlay>

== Construção e manutenção do overlay <sec:overlay>

Seguimos a estratégia com controlador. O _bootstrapper_ lê um ficheiro de configuração, escrito à mão,
que dá a cada nó o seu IP e os seus vizinhos (na topologia dos testes, de 1 a 4, como na figura do
enunciado). Um nó arranca com `ott <ID> <ip_bootstrapper>`, regista-se e
recebe a lista de vizinhos e o transporte de controlo a usar; daí em diante liga-se diretamente aos
vizinhos e nunca mais fala com o _bootstrapper_, que não calcula rotas nem deteta falhas. Os nós arrancam
por qualquer ordem: um vizinho do ficheiro que ainda não existe é tentado de novo a cada 5 s.

Uma ligação estabelece-se com um _handshake_ em três passos. Cada nó aceita até $X_"max" = 4$ vizinhos:
mais do que isso só aumenta o controlo numa rede desta dimensão. Se dois nós se ligarem ao mesmo tempo, fica a
ligação iniciada pelo de ID menor. Um nó que sai avisa com `LEAVE`. Um _crash_ é detetado em milissegundos
pelo ICMP "porta inacessível" que o _kernel_ do nó morto devolve, e uma falha silenciosa (nó parado,
ligação cortada) ao fim de 3 s sem nenhum sinal de vida: resposta a um _probe_, pacote de dados ou
mensagem de controlo.

*Autorreparação.* Cada nó envia periodicamente aos vizinhos a lista dos seus próprios vizinhos, com o grau
de cada um, e guarda esses candidatos mesmo depois de o vizinho que os indicou morrer: é a informação de
que vai precisar quando ficar isolado, e nessa altura já não tem a quem perguntar. Por indicação do
docente, só se cria uma aresta nova quando um nó fica sem nenhum vizinho. Nesse caso mede o RTT aos
candidatos, envia `HELLO` ao melhor e, se for recusado, ao seguinte; um candidato de grau 1 indicado só
por vizinhos mortos fica para o fim, porque ligar dois nós isolados criaria uma ilha. Os candidatos que
recusam por estarem cheios ainda podem contar o nó que falhou; por isso são tentados de novo durante 4 s
antes de se arriscar a ilha (@sec:res-failover). Sem candidatos, o nó volta ao _bootstrapper_. A aresta criada é marcada como dinâmica nos dois lados e fecha quando o nó
volta a ter um vizinho do ficheiro, ou quando um vizinho do ficheiro precisa da vaga. Assim a topologia
volta à original depois de cada falha.

== Métricas e função de custo <sec:custo>

Os vizinhos trocam _probes_ UDP a cada 200 ms. O RTT é medido por quem envia o _probe_, com o mesmo
relógio, o que dispensa sincronização; o atraso num sentido é aproximado por RTT/2. Por ligação
mantêm-se o atraso (SRTT, média móvel com α = 0,125, como no TCP @rfc6298), o _jitter_ (RTTVAR,
desvio médio com β = 0,25), a perda (fração de _probes_ sem resposta entre os últimos 100) e a
capacidade, estimada por _packet pair_ @keshav1991: a cada 5 s, dois _probes_ grandes seguidos, cujo
intervalo à chegada é imposto pela ligação mais lenta. Mede o recetor, que é o sentido em que os dados
viajam, e usa-se a mediana das últimas estimativas; com _jitter_ comparável ao intervalo, a capacidade
fica desconhecida. Cada métrica é convertida num atraso equivalente em milissegundos:

$ C = "SRTT"/2 + min("RTTVAR", 20) + 100 dot p + 10 dot B_"req" / "cap" + 1 $

com a perda $p$ entre 0 e 1, a capacidade e o débito necessário $B_"req" = 2$ Mbit/s (o vídeo com margem)
em Mbit/s, e 1 ms por salto para desempatar pelo número de saltos. Somar penalizações faz a perda e a
falta de capacidade contarem mesmo quando o atraso é quase nulo, como no CORE sem atrasos configurados.
Como o _packet pair_ não vê o tráfego que partilha a ligação, nas ligações ativas o nó conta também os
quadros de cada fluxo: se chegarem menos de 80 % dos 20 por segundo durante 3 s, a ligação está saturada
e o débito recebido conta como capacidade durante 30 s (sem essa memória, a rota oscilava). Uma
ligação ainda sem amostras custa 50 ms, para não ser preferida antes de ser conhecida. Há também modos
"só latência" e "só saltos", usados para medir o ganho das métricas completas.

== Árvores de distribuição <sec:arvores>

*Anúncios.* A cada 2 s, cada servidor inunda a rede com um `ANNOUNCE` com o seu nome, um par
(_epoch_, _seq_) e, por _stream_, o custo, o estado e o `via` (o vizinho de quem o emissor recebe o
fluxo). O _seq_ cresce a cada anúncio e o _epoch_ é o arranque do servidor, para um servidor reiniciado
não ver os anúncios descartados como antigos. Ao receber um anúncio do vizinho $V$, o nó soma-lhe o custo
da ligação e guarda-o na tabela de candidatos, mesmo que seja pior do que o atual, para as alternativas
estarem prontas quando a melhor falhar; um anúncio de uma ronda mais recente substitui o anterior mesmo
com custo pior, para as rotas se adaptarem quando uma ligação piora. A Origem é o candidato de menor custo (_best cost wins_), e o nó só
reenvia o seu anúncio aos outros vizinhos quando este muda (ronda nova, ou custo, saltos ou Origem da sua
rota), com o custo do caminho que realmente usa. Preferimos _best cost wins_ a _first copy wins_, que aproxima só o caminho
mais rápido e não serve para métricas como a perda. Candidatos sem atualização durante 6 s expiram.

*Rotas e ativação.* Por fluxo, o nó escolhe como Origem o candidato de menor custo e guarda uma entrada
como a do enunciado: `{Fluxo: O1/filmeA, Custo: 18.5, Origem: O3, Destinos: [O5], Estado: ativa}`. As
rotas começam inativas, e sem clientes não há tráfego. Um cliente envia `ACTIVATE` à sua Origem; cada nó
acrescenta o pedinte aos Destinos e só propaga o pedido se o fluxo estava inativo, por isso a cadeia para
no primeiro nó que já recebe o fluxo, que passa a replicá-lo para mais um ramo. Cada nó com o fluxo ativo
renova o pedido à Origem a cada 2 s, e um Destino sem renovação durante 6 s é removido. Este _soft state_
dispensa um encerramento rigoroso e trata sozinho os _crashes_; o `DEACTIVATE` é só uma otimização, e a
poda sobe até ao primeiro nó com outros Destinos.

*Ausência de ciclos.* A inundação termina porque, para cada _seq_, só se reenvia quando o custo melhora
estritamente, e os custos são positivos. As rotas não formam ciclos porque a Origem de cada nó tem sempre
custo menor, garantido por três regras: anunciar o custo do caminho usado; nunca escolher como Origem um
vizinho que está nos Destinos; e ignorar candidatos cujo `via` é o próprio nó. Não há _count-to-infinity_,
porque só o servidor gera _seq_ novos. Ciclos momentâneos numa transição são contidos pela verificação
RPF (só se aceitam dados de um fluxo vindos da sua Origem) e por um TTL nos dados.

*Mudanças de rota.* Uma rota inativa segue sempre o melhor candidato. Uma ativa só muda se a melhoria
passar 20 % *e* 2 ms (o limiar absoluto evita trocas por ruído quando o RTT é quase zero) e só 200 ms
depois do primeiro anúncio de uma ronda, para chegar a melhor cópia. A troca é _make-before-break_: o nó
envia `ACTIVATE` à nova Origem e só envia `DEACTIVATE` à antiga quando chega o primeiro pacote pela nova
(ou ao fim de 2 s); entretanto aceita as duas e descarta os repetidos pelo número de sequência. Se a
Origem falhar, morrer ou passar a usar o próprio nó, a troca para o melhor candidato válido é imediata
(_failover_ rápido), sem esperar pelo anúncio seguinte.

*Servidores e clientes.* Um fluxo é o par servidor/_stream_ (por exemplo `O1/filmeA`), com Destinos e
Estado próprios. Cada servidor faz um único anúncio com todas as suas _streams_ e só envia um fluxo que tem
Destinos. O cliente descobre as _streams_ pelos anúncios que chegam ao seu nó, sem servidor de diretório.
O servidor e o cliente de vídeo correm dentro do processo do nó, que continua a encaminhar enquanto
reproduz.

== Alternativas consideradas <sec:alternativas>

A @tab:alternativas resume as principais escolhas, as alternativas rejeitadas e o custo aceite.

#figure(
  table(
    columns: (3.6cm, 1fr),
    align: left,
    table.hline(),
    table.header([*Escolha* (_vs._ alternativa)], [*Porquê e contrapartida*]),
    table.hline(stroke: 0.5pt),
    [_Bootstrapper_, Estr. 2 (_vs._ vizinhos manuais, Estr. 1)], [Topologia num só ficheiro; um nó arranca só com um endereço. O _bootstrapper_ só é ponto único no arranque.],
    [Anúncios do servidor, Estr. 1 (_vs._ pedido do cliente, Estr. 2)], [As rotas e as alternativas já existem quando o cliente pede ou um caminho falha; a Estr. 2 exige que o servidor conheça a topologia, ou uma inundação por pedido. Custo: anúncios a cada 2 s sem clientes.],
    [_Soft state_ (_vs._ só encerramento explícito)], [Um _crash_ deixava ramos ativos para sempre; custa uma renovação por aresta a cada 2 s.],
    [Controlo em UDP fiável (_vs._ TCP)], [_Crash_ detetado em 15 ms por ICMP e um só transporte; custa 650 linhas e não tem controlo de congestionamento.],
    [JSON no controlo (_vs._ binário)], [Legível nos _logs_ e no Wireshark e extensível; o tamanho não importa no controlo (os dados são binários).],
    [JPEG sem RTP (_vs._ RTP do livro)], [O nosso cabeçalho já tem _seq_ e _timestamp_; o RTP não tem o fluxo nem o emissor (RPF).],
    [Um quadro por datagrama (_vs._ fragmentar)], [Mais simples; perder um fragmento IP perde o quadro.],
    [_Make-before-break_ pelo 1.º pacote (_vs._ tempo fixo)], [Um tempo fixo espera de mais (tráfego duplicado) ou corta o vídeo se o caminho novo demorar.],
    [Medição passiva em quadros (_vs._ _bytes_)], [O ritmo é fixo (20/s) e o tamanho varia: em _bytes_, quadros pequenos pareciam saturação.],
    [_Buffer_ de 5 quadros (_vs._ maior)], [250 ms cobrem o _jitter_ e um _failover_ por ICMP; cobrir uma falha silenciosa custava 3 s de atraso.],
    table.hline(),
  ),
  caption: [Escolhas de desenho, alternativas rejeitadas e contrapartidas.],
) <tab:alternativas>
