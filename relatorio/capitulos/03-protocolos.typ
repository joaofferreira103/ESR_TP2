#import "../template.typ": todo

// Cerca de 2 páginas. Fonte: secção técnica do decisoesTP.txt.
= Especificação dos protocolos <sec:protocolos>

== Formato das mensagens <sec:mensagens>

=== Bootstrapper
#todo[REGISTER / NEIGHBORS / ERROR, um JSON por datagrama UDP na porta 4999.]

=== Controlo entre vizinhos
#todo[segmento UDP com cabeçalho de 14 bytes (versão, tipo, conn_id, seq, ack) e o JSON;
tabela com as mensagens: HELLO, HELLO_ACK, HELLO_REJECT, HELLO_CONFIRM, LEAVE, NEIGHBOR_LIST,
ANNOUNCE, ACTIVATE, DEACTIVATE, PING.]

=== Probes
#todo[PROBE / PROBE_REPLY e PROBE_PAIR na porta 5002.]

=== Dados
#todo[cabeçalho binário (versão, tipo, TTL, seq, timestamp, emissor, fluxo) e o quadro JPEG; figura
do formato.]

== Interações <sec:interacoes>
#todo[diagramas de sequência: arranque de um nó (REGISTER → HELLO em 3 passos → ANNOUNCE atuais);
um cliente pede uma stream (ACTIVATE até ao primeiro nó ativo); troca de Origem com make-before-break.]

== Transporte de controlo em UDP fiável <sec:udp>
#todo[ACK seletivo, retransmissão com RTO do RFC 6298 @rfc6298, janela de 32, ordem, canal por
vizinho, KEEPALIVE e deteção de crash por ICMP; porque UDP; TCP continua disponível.]
