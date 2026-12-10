#import "../template.typ": todo

// Cerca de 3,5 páginas: é onde está a apreciação crítica. Fonte: docs/resultados_testes_core.md,
// docs/erros_testes.md, docs/testes_fase5.md, docs/testes_fase6.md e as pastas logs_*.
= Testes e resultados <sec:testes>

== Topologias e metodologia <sec:metodologia>
#todo[cenários 1, 2 e 3 do enunciado; topologia_ott.xml e topologia_ott_bw.xml (link n5–n9 a 1 Mbps);
testes unitários; como se mediu (logs, qoe, visualizador).]

== Construção e manutenção do overlay <sec:res-overlay>
#todo[arranque em qualquer ordem, deteção de falhas (LEAVE, crash, freeze) e reparação (Fase 2),
com os erros encontrados e corrigidos.]

== Métricas <sec:res-metricas>
#todo[atraso, jitter, perda e capacidade medidos contra o configurado no CORE.]

== Árvores e streaming <sec:res-streaming>
#todo[árvore partilhada (replicação no O6), 2 servidores, sem clientes sem tráfego, troca de stream,
servidor reiniciado, perda num link (V3).]

== Mudanças de rota e falhas <sec:res-failover>
#todo[tabela: make-before-break (0 interrupções), crash (1 quadro perdido), freeze (3,2 s);
gráfico do buffer do visualizador.]

== Largura de banda <sec:res-largura>
#todo[custo completo contra só latência no link de 1 Mbps (B1a/B1b); erro 9 e o limite da fila.]

== Apreciação crítica <sec:critica>
#todo[o que funciona bem, limitações (deteção em 3 s nas falhas silenciosas, sem admissão de fluxos,
desfasamento dos relógios, fragmentação IP dos quadros) e o que faríamos de outra forma.]
