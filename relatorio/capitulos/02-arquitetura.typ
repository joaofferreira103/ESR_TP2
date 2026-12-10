#import "../template.typ": todo

// Cerca de 2 páginas. Fonte: decisoesTP.txt, docs/arvores.md.
= Arquitetura da solução <sec:arquitetura>

#todo[figura da visão geral: underlay do CORE, nós overlay, servidores O1 e O8, clientes O7, O9 e O10,
bootstrapper no n25 (imagens/).]

== Construção do overlay <sec:overlay>
#todo[bootstrapper com ficheiro de configuração (estratégia 2 do enunciado) e funcionamento
distribuído depois do arranque; identidade dos nós por nome; X_MAX vizinhos; handshake em 3 passos.]

== Monitorização e autorreparação <sec:reparacao>
#todo[probes como heartbeat; deteção de falhas (LEAVE, ICMP, 3 s sem sinal de vida, erro 9);
gossip de vizinhos e aresta nova só quando o nó fica isolado; arestas dinâmicas.]

== Métricas e função de custo <sec:custo>
#todo[SRTT, RTTVAR, perda, capacidade por _packet pair_; a fórmula do custo em ms equivalentes;
porque não só a latência; modos full/latency/hops.]

== Árvores de distribuição <sec:arvores>
#todo[ANNOUNCE por flooding com (epoch, seq) e "best cost wins"; tabela de candidatos e escolha da
Origem; ativação por _soft state_ (ACTIVATE/DEACTIVATE, renovação, expiração); prevenção de ciclos;
histerese e janela de estabilização; make-before-break e failover rápido.]

== Servidores, fluxos e clientes <sec:fluxos>
#todo[fluxo = (servidor, stream); descoberta das streams pelos ANNOUNCE; sem clientes não há
tráfego; papéis servidor e cliente dentro do processo do nó.]
