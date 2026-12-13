#import "../template.typ": todo

// Cerca de 3 páginas: é onde está a apreciação crítica. Fonte: docs/resultados_testes_core.md,
// docs/erros_testes.md, docs/testes_fase5.md, docs/testes_fase6.md e as pastas logs_*.
= Testes e resultados <sec:testes>

== Metodologia <sec:metodologia>

Os testes foram feitos no CORE com a topologia da @fig:overlay (cenário 3), derivada da figura do
enunciado: 10 _routers_ com OSPF, 5 _switches_ e 10 sistemas terminais, mais o _host_ do _bootstrapper_.
Uma segunda versão limita a 1 Mbps a ligação física que suporta a aresta O3–O5, abaixo do débito do
vídeo. Atrasos, _jitter_ e perdas foram configurados nas ligações do CORE durante os testes, e os
resultados retirados dos _logs_, dos comandos dos nós e do visualizador. Cada fase foi testada no CORE
antes da seguinte; cada erro encontrado foi registado (condição, observação, causa, correção) e testado
de novo depois de corrigido.

== Construção e manutenção do overlay <sec:res-overlay>

Os 10 nós registaram-se em cerca de 1 s, por qualquer ordem, e a rede ficou estável durante 10 minutos.
As métricas seguem o configurado; o CORE aplica atraso e perda nos dois sentidos, por isso 20 ms deram
um SRTT de 41 ms (custo de 1,6 para 22 ms em menos de 10 s), 10 % de perda deram cerca de 19 % nos
_probes_, e um limite de 1 Mbps deu 1,0 Mbit/s de capacidade ao fim de 25 s. Uma saída foi detetada em
2 a 3 ms (`LEAVE`), um _crash_ em cerca de 15 ms (ICMP) e uma falha silenciosa em 3 s; um nó isolado
criou uma aresta dinâmica em cerca de 6 ms, fechada quando o vizinho original voltou; e uma pausa de 5 s
da VM não derrubou nenhuma ligação.

Os testes revelaram dez problemas, todos corrigidos e testados de novo (@tab:erros). Quase todos só
aparecem com a temporização real do emulador: tempestades de ligações quando um nó parado volta, pausas
da VM, _jitter_ confundido com a dispersão do _packet pair_.

#figure(
  table(
    columns: (0.4cm, 1.1fr, 1fr),
    align: left,
    table.hline(),
    table.header([], [*Problema*], [*Correção*]),
    table.hline(stroke: 0.5pt),
    [1], [Reparação liga dois nós isolados (ilha).], [Grau no _gossip_; grau 1 no fim.],
    [2], [Nó parado que volta aceita ligações velhas.], [_Handshake_ em 3 passos, fila limitada.],
    [3], [Arestas dinâmicas ocupam vagas do ficheiro.], [Cedem o lugar aos vizinhos do ficheiro.],
    [4], [Reparação falsa durante o erro 2.], [Corrigido com o 2; deteção da pausa local.],
    [5], [_Packet pair_ com _jitter_: capacidades falsas.], [Desconhecida se dispersão < 2 RTTVAR.],
    [6], [Perda estimada oscila entre 6 e 22 %.], [Só _probes_ enviados há mais de 1 s.],
    [7], [Pausa da VM: ligação de 0,5 ms custa 91 ms.], [Termo do _jitter_ limitado a 20 ms.],
    [8], [Ilha de até 5 s ao fechar arestas dinâmicas.], [Religar logo aos vizinhos do ficheiro.],
    [9], [Ligação congestionada dada como morta.], [Dados e controlo são sinal de vida.],
    [10], [Ilha de dois clientes sem o seu vizinho.], [Tentar de novo os candidatos cheios.],
    table.hline(),
  ),
  caption: [Problemas encontrados nos testes e correções.],
) <tab:erros>

== Árvores e streaming <sec:res-streaming>

Com 2 servidores e 4 _streams_, os clientes descobriram as 4 _streams_ pelos anúncios. Um cliente recebeu
o primeiro quadro em 210 a 290 ms (o _buffer_ de 250 ms domina), sem perda, com _jitter_ de 0,4 a 1 ms e
sem interrupções em sessões de vários minutos (até 4552 quadros). Com o O7 e o O10 na mesma _stream_, a
árvore partilha o ramo até ao O6, que recebeu 11751 quadros e reenviou 22773: cada quadro chega uma vez
e sai duas.

Com três clientes na mesma _stream_, cada `parar` podou o ramo só até ao primeiro nó com outros
Destinos (sem o O10, a poda parou no O5, que servia o O9); depois do último, o O1 deixou de gerar
quadros em 2 ms e as rotas ficaram inativas.

== Mudanças de rota e falhas <sec:res-failover>

Com o O9 a ver `O1/filmeA` e a rota do O5 pelo O3, mediu-se no cliente o efeito de três formas de trocar
de Origem (@tab:failover).

#figure(
  table(
    columns: (2.3cm, 1.9cm, 1fr),
    align: left,
    table.hline(),
    table.header([*Teste*], [*Origem*], [*Efeito no O9*]),
    table.hline(stroke: 0.5pt),
    [30 ms em O3–O5], [O3 → O4], [0 interrupções, 0 % perda; `DEACTIVATE` 22 ms depois do `ACTIVATE`.],
    [De volta a 0 ms], [O4 → O3], [0 interrupções, 0 % perda; `DEACTIVATE` 7 ms depois.],
    [_Crash_ do O3], [O3 → O4], [Deteção por ICMP, troca em 1 ms; 1 quadro perdido, 0 interrupções.],
    [_Freeze_ do O3], [O3 → O4], [Deteção em 3 s, troca em 3 ms; 1 interrupção de 3,2 s.],
    table.hline(),
  ),
  caption: [Mudanças de Origem do O5, vistas no cliente O9.],
) <tab:failover>

O _make-before-break_ troca de Origem sem perder quadros: durante cerca de 20 ms o O5 recebe pelas duas e
descarta os repetidos. Num _crash_, o ICMP e o _failover_ pela tabela de candidatos fazem a troca caber
no _buffer_. A falha silenciosa é o pior caso: a interrupção dura a deteção (3 s) menos o _buffer_.

Quando cai o O6, o O7 e o O10, que só o têm a ele, ficam isolados. Na primeira execução, o O4 e o O5,
ainda sem terem detetado a falha, recusaram o O7 por estarem cheios, e o O7 ligou-se ao O10: uma ilha
sem rotas, 45 s sem vídeo (erro 10). Com a correção, o O10 ligou-se ao O5 em 6 ms e o O7 ao O4 em 30 ms, com
interrupções de 0 a 250 ms (_crash_), 20 a 129 ms (`LEAVE`) e 3 s (_freeze_, em que o O7 só foi aceite
na nova tentativa, 0,5 s depois). Quando o O6 voltou, as arestas dinâmicas fecharam e a topologia voltou
à do ficheiro em 40 ms.

== Largura de banda <sec:res-largura>

Com a aresta O3–O5 limitada a 1 Mbps, o caminho pelo O3 é o mais curto em saltos e em latência mas não
tem capacidade para o vídeo. Com o custo completo, o O5 mediu 1,0 Mbit/s nessa ligação, que passou a
custar cerca de 23 ms contra 2 ms das outras, e a rota foi pelo O4, sem perda. Com o custo só de
latência, a rota foi pelo O3: a fila encheu, o atraso subiu, a rota fugiu para o O4, a fila esvaziou e
a rota voltou, em oscilação, com 3 % de perda e 4 interrupções. Os quadros presos na fila chegavam em
rajada e o _buffer_ do cliente chegou a 41 quadros (2 s de atraso), o que motivou o limite de 10.

Com o O4 congelado, a ligação de 1 Mbps ficou o único caminho: os _probes_ ficaram presos na fila atrás
do vídeo e o O3 e o O5 deram-se como mortos um ao outro, em ciclo (erro 9). Sem nenhum caminho com
capacidade, nenhuma rota resolve.

Para a medição passiva, limitámos a 10 Mbps os dois caminhos do O5 e enviámos 9,5 Mbit/s de tráfego
cruzado na ligação O3–O5, por onde o O9 recebia o vídeo. O _packet pair_ continuava a medir 10 Mbit/s;
em cerca de 3 s o O5 deu a ligação como saturada (68 % dos quadros, 1,0 Mbit/s disponível, custo de 4
para 39,5 ms) e 0,6 s depois trocou para o O4 com _make-before-break_. O O9 teve uma interrupção de
100 ms e nenhuma perda. A penalização expirou ao fim de 30 s com o tráfego ainda a correr, e a rota
voltou ao O3 e saiu de novo 6 s depois, pelo atraso dos _probes_ na fila.

== Apreciação crítica <sec:critica>

A solução cumpre os requisitos do enunciado: a _overlay_ forma-se a partir do _bootstrapper_ e mantém-se
distribuída com a entrada e saída de nós; as rotas usam métricas medidas e adaptam-se às condições da
rede; cada fluxo passa no máximo uma vez em cada ligação; dois servidores com duas _streams_ servem vários
clientes ao mesmo tempo; não há tráfego sem clientes; e as mudanças de rota e os _crashes_ de nós com
alternativa não interrompem o vídeo. Testámos só a topologia do cenário 3, que contém os casos dos
cenários 1 e 2. As principais limitações, e porque ficaram, são:

- *falhas silenciosas* custam 3 s de vídeo: detetá-las mais cedo daria falsos positivos com perda;
- *tempos fixos* (anúncios, expirações, histerese), escolhidos para o CORE: na VM carregada, o ruído
  passou os 2 ms da histerese e, no B2, a rota ativa trocou 15 vezes em 4 min (2 interrupções de
  150 ms); subir a histerese resolveria, mas não a mudámos depois dos testes;
- *otimização da árvore* adiada por indicação do docente: cada nó escolhe o melhor caminho mesmo com um
  ramo ativo ao lado (no P1, o O6 abriu um segundo caminho desde o O1 com o O5 já a receber o fluxo);
- *sem admissão de fluxos:* a saturação só é vista depois de o fluxo passar pela ligação;
- *perda medida em ida e volta:* medir só o sentido dos dados exigia que o recetor contasse os
  _probes_ do vizinho;
- *servidor reiniciado* reconhecido por um salto de mais de 100 no _seq_; levar o _epoch_ (que o anúncio
  já tem) no cabeçalho dos dados seria exato, mas mudava o formato dos dados já testado;
- *regresso ao _bootstrapper_* de um nó sem candidatos: pouco útil, porque devolve os vizinhos do
  ficheiro, que o nó já tenta; ficou como último recurso;
- *controlo UDP sem controlo de congestionamento:* o tráfego de controlo é pequeno e a janela de 32
  mensagens limita-o, mas numa ligação congestionada as retransmissões somam-se à fila;
- *fragmentação IP* (um quadro de 9 KB perde-se com um fragmento) e *relógios independentes* do servidor e
  do cliente (um atraso do servidor esvazia o _buffer_ sem falha na rede).

A decisão que mais ajudou foi separar as regras, testadas sem rede, dos serviços que as ligam à rede:
os problemas encontrados no CORE foram reproduzidos em testes unitários antes de serem corrigidos.
