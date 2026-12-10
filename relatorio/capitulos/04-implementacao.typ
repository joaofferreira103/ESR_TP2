#import "../template.typ": todo

// Cerca de 1,5 páginas. Fonte: README.md, ott/, ott/config.py.
= Implementação <sec:implementacao>

== Organização do código <sec:codigo>
#todo[Python 3 só com a biblioteca padrão (Tkinter e Pillow na janela do cliente); módulos de ott/
e o papel de cada um; camadas lógica pura / serviço (ex.: RoutingTable e RoutingService).]

== Concorrência <sec:concorrencia>
#todo[threads por vizinho, de dados, de probes e de temporizadores; lock global com a regra de nunca
fazer I/O com o lock.]

== Streaming e cliente <sec:streaming>
#todo[servidor MJPEG baseado no código do livro @kurose2025; buffer de reprodução (5 quadros, limite
de 10); métricas QoE, com o jitter do RFC 3550 @rfc3550; modo com e sem janela.]

== Parâmetros <sec:parametros>
#todo[tabela com os parâmetros principais e a justificação (ANNOUNCE_INTERVAL, DEAD_TIMEOUT,
HYSTERESIS, MBB_TIMEOUT, CLIENT_BUFFER_FRAMES, ...).]

== Ferramentas de teste <sec:ferramentas>
#todo[scripts/core.sh, comandos no nó (vizinhos, metricas, rotas, dados, qoe) e o visualizador
(captura em imagens/).]
