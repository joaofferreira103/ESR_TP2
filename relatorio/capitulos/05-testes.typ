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

#todo[cenários 1 e 2 do enunciado (4 e 6 nós), com `core_cenario1.json` e `core_cenario2.json`:
árvore e vídeo.]

== Construção e manutenção do overlay <sec:res-overlay>

Os 10 nós registaram-se em cerca de 1 s, por qualquer ordem, e a rede ficou estável durante 10 minutos.
As métricas seguem o configurado (@tab:overlay); o CORE aplica atraso e perda nos dois sentidos, por isso
20 ms dão cerca de 41 ms de RTT e 10 % de perda dão cerca de 19 % nos _probes_. Sem limite de largura de
banda, a capacidade medida reflete só o ritmo da VM e não tem significado.

#figure(
  table(
    columns: (auto, 1fr),
    align: left,
    table.hline(),
    table.header([*Teste*], [*Resultado*]),
    table.hline(stroke: 0.5pt),
    [Atraso de 20 ms], [SRTT de 0,5 para 41 ms; custo de 1,6 para 22 ms em menos de 10 s.],
    [Perda de 10 %], [Cerca de 19 % nos _probes_, estável depois da correção do erro 6.],
    [Limite de 1 Mbps], [Capacidade de 1,0 Mbit/s ao fim de 25 s; custo cerca de 20 ms mais alto.],
    [Saída / _crash_], [Detetados em 2 a 3 ms (`LEAVE`) e em cerca de 15 ms (ICMP).],
    [Falha silenciosa], [Detetada em cerca de 3 s.],
    [Nó isolado], [Aresta dinâmica em cerca de 6 ms, fechada quando o vizinho original volta.],
    [VM parada 5 s], [Todos os nós detetam a pausa local; nenhuma ligação perdida.],
    table.hline(),
  ),
  caption: [Testes da _overlay_ e das métricas.],
) <tab:overlay>

Os testes revelaram nove problemas, todos corrigidos e testados de novo (@tab:erros). Quase todos só
aparecem com a temporização real do emulador: tempestades de ligações quando um nó parado volta, pausas
da VM, _jitter_ confundido com a dispersão do _packet pair_.

#figure(
  table(
    columns: (auto, 1fr, 1fr),
    align: left,
    table.hline(),
    table.header([], [*Problema*], [*Correção*]),
    table.hline(stroke: 0.5pt),
    [1], [A reparação liga dois nós isolados (ilha).], [Grau no _gossip_; candidatos de grau 1 no fim.],
    [2], [Nó parado que volta aceita ligações abandonadas.], [_Handshake_ em 3 passos, fila limitada.],
    [3], [Arestas dinâmicas ocupam as vagas do ficheiro.], [Cedem o lugar aos vizinhos do ficheiro.],
    [4], [Reparação falsa durante o erro 2.], [Corrigido com o 2; deteção da pausa local.],
    [5], [_Packet pair_ com _jitter_ dá capacidades falsas.], [Desconhecida se a dispersão for menor que 2 RTTVAR.],
    [6], [Perda estimada oscila entre 6 e 22 %.], [Contar só _probes_ enviados há mais de 1 s.],
    [7], [Pausa da VM: ligação de 0,5 ms a custar 91 ms.], [Termo do _jitter_ limitado a 20 ms.],
    [8], [Ilha de até 5 s ao fechar arestas dinâmicas.], [Religar logo aos vizinhos do ficheiro.],
    [9], [Ligação congestionada dada como morta.], [Dados e controlo contam como sinal de vida.],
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

#todo[S5 (sem clientes não há tráfego), S8 (servidor reiniciado), S9 (perda de 5 %: perda de quadros com
a fragmentação IP) e S10 (atraso e _jitter_): valores por registar.]

== Mudanças de rota e falhas <sec:res-failover>

Com o O9 a ver `O1/filmeA` e a rota do O5 pelo O3, mediu-se no cliente o efeito de três formas de trocar
de Origem (@tab:failover).

#figure(
  table(
    columns: (auto, auto, 1fr),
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

== Largura de banda <sec:res-largura>

Com a aresta O3–O5 limitada a 1 Mbps, o caminho pelo O3 é o mais curto em saltos e em latência mas não
tem capacidade para o vídeo. Com o custo completo, o O5 mediu 1,0 Mbit/s nessa ligação, que passou a
custar cerca de 23 ms contra 2 ms das outras, e a rota foi pelo O4, sem perda. Com o custo só de
latência, a rota foi pelo O3: a fila encheu, o atraso subiu, a rota fugiu para o O4, a fila esvaziou e
a rota voltou, em oscilação, com 3 % de perda e 4 interrupções. Os quadros presos na fila chegavam em
rajada e o _buffer_ do cliente chegou a 41 quadros (2 s de atraso), o que motivou o limite de 10.

Com o O4 congelado, a ligação de 1 Mbps ficou o único caminho. As respostas aos _probes_ ficaram presas
na fila atrás do vídeo (SRTT de 3 ms para 2 s) e o O3 e o O5 deram-se como mortos um ao outro, em ciclo
(erro 9: 34 interrupções). Contar os dados e o controlo como sinal de vida manteve a ligação durante a
congestão, mas o vídeo continuou degradado e o canal de controlo acabou por falhar, porque a fila do
emulador chega a cerca de 10 s de atraso. Sem nenhum caminho com capacidade, nenhuma rota resolve.

#todo[teste B2 (medição passiva com tráfego cruzado numa ligação de 10 Mbps): tempo até à deteção da
saturação, largura de banda disponível medida e troca de rota.]

== Apreciação crítica <sec:critica>

A solução cumpre os requisitos do enunciado: a _overlay_ forma-se a partir do _bootstrapper_ e mantém-se
distribuída com a entrada e saída de nós; as rotas usam métricas medidas e adaptam-se às condições da
rede; cada fluxo passa no máximo uma vez em cada ligação; dois servidores com duas _streams_ servem vários
clientes ao mesmo tempo; não há tráfego sem clientes; e as mudanças de rota e os _crashes_ não
interrompem o vídeo. As principais limitações são:

- *falhas silenciosas* custam até 3 s de vídeo; detetá-las mais cedo daria falsos positivos com perda;
- *sem admissão de fluxos:* a saturação só é vista depois de o fluxo passar pela ligação, e um fluxo é
  ativado mesmo num caminho sem capacidade;
- *fragmentação IP:* um quadro de 9 KB ocupa vários fragmentos, e perder um perde o quadro inteiro;
- *relógios independentes:* um atraso no servidor pode esvaziar o _buffer_ sem nenhuma falha na rede;
- *partições:* um nó separado do servidor só o esquece ao fim de 6 s.

O controlo em UDP fiável deu-nos a deteção de _crashes_ em milissegundos e um único transporte, à custa
de cerca de 600 linhas. A decisão que mais ajudou foi separar as regras, testadas sem rede, dos serviços
que as ligam à rede: os problemas encontrados no CORE foram reproduzidos em testes unitários antes de
serem corrigidos.
