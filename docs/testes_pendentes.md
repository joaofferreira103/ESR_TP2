# Testes pendentes no CORE (revisão de 2026-12-13)

Dois testes que o docente deve fazer na defesa ("vai brincar à volta das árvores") e que ainda não estão registados.

Configuração: `configs/core_streaming.json` (O1 e O8 servidores; O7, O9 e O10 clientes sem janela), topologia `topologias/topologia_ott.xml` sem atrasos. Em cada terminal da VM, na raiz do projeto:

    c() { sudo CONFIG=configs/core_streaming.json bash scripts/core.sh "$@"; }

Visualizador num terminal à parte (http://localhost:8080):

    python3 -m ott.viewer --config configs/core_streaming.json

Função auxiliar para ler os contadores do plano de dados de todos os nós (a resposta a `cmd` vai para `logs/<ID>.out`):

    dados_todos() { for n in O1 O2 O3 O4 O5 O6 O7 O8 O9 O10; do c cmd $n dados; sleep 0.3; tail -n 5 logs/$n.out; done; }

(cada nó tem no máximo 4 fluxos, por isso a resposta cabe nas últimas 5 linhas do `.out`; a primeira é "Dados de <ID>").

## P1. Nenhum fluxo ativo sem clientes (sem tráfego deixado para trás)

Objetivo: mostrar que, quando um cliente sai, o ramo é podado até ao primeiro nó com outros Destinos, que o resto da árvore não é afetado, e que no fim não sobra tráfego nenhum, mas as rotas continuam lá (inativas).

    c start
    # esperar 10 s
    c cmd O7 "ver O1/filmeA"
    c cmd O10 "ver O1/filmeA"
    c cmd O9 "ver O1/filmeA"
    # esperar 10 s; anotar as Origens e os Destinos:
    for n in O1 O2 O3 O4 O5 O6; do c cmd $n rotas; done

Passo 1, poda parcial (o O6 ainda tem o O10):

    c cmd O7 parar
    dados_todos; sleep 5; dados_todos

**Esperado:** `rotas` do O6 com `Destinos [O10]`; os "entregues ao cliente" do O7 param; os "reenviados" do O6 passam a subir metade (1 cópia por quadro em vez de 2); o resto da árvore igual.

Passo 2, poda de um ramo inteiro:

    c cmd O10 parar
    dados_todos; sleep 5; dados_todos

**Esperado:** no log do O6, `DEACTIVATE O1/filmeA -> <Origem> (sem Destinos)`; os "recebidos" do O6 deixam de subir; a poda sobe até ao primeiro nó que também serve o O9 e para aí.

Passo 3, sem clientes:

    c cmd O9 parar
    dados_todos; sleep 5; dados_todos
    for n in O1 O2 O3 O4 O5 O6; do c cmd $n rotas; done

**Esperado:** "gerados" do O1 igual nas duas leituras (o servidor parou); nenhum contador sobe em nenhum nó; `rotas` mostra as rotas todas, mas `inativa`; o visualizador não mostra setas azuis.

Variantes (o cliente desaparece sem `parar`), repetir o passo 1 com:
- `c crash O7`: o O6 deve tirar o O7 dos Destinos em ~15 ms (ICMP);
- `c freeze O7`: em ~3 s (sem resposta aos probes). `c unfreeze O7` no fim.

Variante make-before-break: repetir o M1 de `docs/testes_fase6.md` e confirmar com `dados` na Origem antiga que deixa de reenviar para o O5 no máximo 2 s depois da troca.

## P2. Derrubar o O6 (O7 e O10 só têm o O6 como vizinho)

Objetivo: o O7 e o O10 ficam isolados. Mostrar que voltam a ter vídeo pela autorreparação, quanto tempo demora, e o que acontece quando o O6 volta.

O que deve acontecer: cada um fica com 0 vizinhos, mede os candidatos que aprendeu pelo gossip do O6 (O4, O5 e o outro cliente) e envia HELLO ao melhor. O outro cliente (grau 1, indicado só pelo O6, que morreu) fica para o fim, para não formar uma ilha de dois clientes (erro 1). O O4 e o O5 ficam com 3 vizinhos e aceitam. Ao ficar "up", o vizinho novo envia logo os ANNOUNCE atuais, a rota aparece e o fluxo pedido pelo cliente é ativado sozinho.

    c start
    # esperar 10 s
    c cmd O7 "ver O1/filmeA"
    c cmd O10 "ver O8/filmeC"
    # esperar 10 s
    c crash O6
    # esperar 10 s
    c cmd O7 vizinhos
    c cmd O7 qoe
    c cmd O10 qoe
    grep -E "perdi|isolado|reparação|dinâmic|rota O1/filmeA" logs/O7.log
    grep -E "perdi|isolado|reparação|dinâmic|rota O8/filmeC" logs/O10.log

**Esperado:** "vizinho dinâmico" O4 ou O5 no O7 e no O10 (nunca um ao outro); vídeo de volta, com 1 interrupção curta (deteção + medição dos candidatos + handshake + ativação).

Volta do O6:

    c start O6
    # esperar 10 s
    c cmd O7 vizinhos
    c cmd O7 qoe
    grep -E "dinâmic|LEAVE|rota O1/filmeA" logs/O7.log | tail

**Esperado:** o O7 e o O10 voltam a ligar-se ao O6 e fecham as arestas dinâmicas; a topologia volta à do ficheiro. Ver se a troca de volta para o O6 corta o vídeo (fecho da aresta dinâmica = failover, sem make-before-break).

Repetir com `c cmd O6 sair` (LEAVE) e com `c freeze O6` / `c unfreeze O6` (deteção em 3 s).

Para explicar na defesa: os clientes têm um só vizinho porque a figura do enunciado é assim. Com 1 vizinho não há rota alternativa e a falha desse vizinho isola o cliente; a recuperação depende da autorreparação, por indicação do docente só quando o nó fica isolado. Alternativa: dar 2 vizinhos a cada cliente no ficheiro (ex.: O7–O5), com failover pela tabela de candidatos em milissegundos, à custa de mais probes e de mudar a topologia da figura.

## P3. Controlo em UDP com latência grande (RTO acima do inicial)

Objetivo: confirmar a correção do RTO (`ott/transport/udp.py`, RFC 6298). Com um RTT maior do que o RTO inicial (0,5 s), antes da correção cada mensagem de controlo era retransmitida pelo menos uma vez e o RTO nunca aprendia o RTT. Agora, depois das primeiras retransmissões, o RTO sobe acima do RTT e as mensagens passam a ir uma só vez.

Não há contador de retransmissões, por isso conta-se no fio. Os segmentos DATA do controlo levam JSON e têm mais de 100 bytes; ACK e KEEPALIVE têm 42. Os dados (5001) e os probes (5002) ficam de fora.

Topologia `topologias/topologia_ott.xml`, link **n5–n9** (O5–O3). O controlo entre os dois usa os IPs do overlay (O3 10.0.15.1, O5 10.0.23.1), que passam por esse link (`traceroute -n 10.0.15.1` no n5: primeiro salto 10.0.9.2).

Passo 1, referência sem atraso:

    c start
    # esperar 20 s
    # no terminal do n5 (O5), contar os segmentos DATA do controlo durante 60 s:
    timeout 60 tcpdump -l -i any -n -q 'udp and host 10.0.15.1 and host 10.0.23.1 and not port 5001 and not port 5002 and greater 100' > /tmp/p3.txt 2>/dev/null; wc -l < /tmp/p3.txt

Passo 2, com **Delay = 700 ms** no link n5–n9 (RTT de cerca de 1,4 s, o CORE aplica o atraso nos dois sentidos):

    # esperar 20 s depois de mudar o atraso
    timeout 60 tcpdump -l -i any -n -q 'udp and host 10.0.15.1 and host 10.0.23.1 and not port 5001 and not port 5002 and greater 100' > /tmp/p3.txt 2>/dev/null; wc -l < /tmp/p3.txt
    c cmd O5 vizinhos
    grep -E "retransmiss|falhado|O3" logs/O5.log | tail
    grep -E "retransmiss|falhado|O5" logs/O3.log | tail

**Esperado:** contagem no passo 2 próxima da do passo 1 (com o erro antigo era cerca do dobro); O3 continua "up" nos vizinhos do O5; nenhum "sem confirmação após 8 retransmissões". Com 700 ms, as rotas devem fugir do link O3–O5 (custo alto), o que também se pode registar.

    c stop
    cp -r logs logs_testes/rto_latencia

Voltar a pôr Delay = 0 no fim.

## Resultados

| Teste | Data | Resultado | Notas |
|---|---|---|---|
| Unitários na VM | 2026-12-13 | 338/339 à 1.ª; T8 isolado 20/20 OK | `test_t8_dynamic_edge_closed_when_static_neighbor_returns` falhou 1 vez: o O4 tirou o O10 por fecho do canal, sem registar "O10 saiu" (LEAVE). A aresta fecha na mesma; corrida rara entre LEAVE e CLOSE, não reproduzida |
| P1 passo 1 (poda parcial) | 2026-12-13 | OK | logs_testes/P1_parar. `parar` no O7 (14:30:30): DEACTIVATE O7→O6 e o O6 fica com Destinos [O10], sem propagar; "reenviados" do O6 passam de +400 para +200 por 10 s; QoE final do O7: 0 % perda, 0 interrupções |
| P1 passo 2 (poda de ramo) | 2026-12-13 | OK | `parar` no O10 (14:31:19): O6 sem Destinos, DEACTIVATE O6→O5 e a poda para no O5 (ainda serve o O9); contadores do O6 param (recebidos 1816, reenviados 2636 até ao fim) |
| P1 passo 3 (sem clientes) | 2026-12-13 | OK | `parar` no O9 (14:31:55): DEACTIVATE O9→O5→O3→O1 em 2 ms; "gerados" do O1 fica em 2543 nas 3 leituras seguintes; nenhum contador sobe; rotas todas presentes mas inativas. O9 sem perdas nem interrupções durante o teste todo |
| P1 crash / freeze do cliente | 2026-12-13 | OK | logs_testes/P1. crash O7 (14:14:32): o O6 perde o O7 por ICMP e tira-o dos Destinos logo (na leitura de `rotas` seguinte já só tem [O10]); "reenviados" do O6 passam de +400 para +200 por 10 s (1 cópia por quadro); O9 e O10 sem perdas nem interrupções. freeze O7 (14:16:51): deteção pelos probes em cerca de 3 s, mesmo efeito. Ao voltar, o O7 liga-se ao O6 e o fluxo é reativado sozinho. Nota: a saída do Destino por queda do vizinho não fica no log (só aparece "Destino X saiu (DEACTIVATE)") |
| P1 make-before-break (espontâneo) | 2026-12-13 | OK | Trocas de Origem com o fluxo ativo (O6: O4↔O5; O3: O1↔O2): DEACTIVATE à antiga 25 a 45 ms depois do ACTIVATE à nova, quando chega o 1.º pacote por ela; poda da Origem antiga até ao O1; 0 perdas nos clientes. O buffer do O9 passou de 4 para 3 quadros na troca do O3 (14:15:19) e ficou em 3: sem congelados nem interrupções |
| P2 crash O6 | 2026-12-13 | FALHOU → corrigido (por repetir) | logs_testes/P2_crash. O7 deteta o O6 por ICMP (14:35:02.062) e repara 1 ms depois: O5 e O4 recusam "full" (ainda contam o O6, morto há 4 ms); liga-se ao O10, que ficara para o fim (suspeito) e ainda não tinha detetado a falha. Ilha {O7, O10} sem rotas até o O6 voltar (45 s sem vídeo nos dois). Correção: REPAIR_FULL_WAIT (repair.py) |
| P2 crash O6 (depois da correção) | 2026-12-13 | OK | logs_testes/P2_crash2. O10 deteta a falha por ICMP (14:42:00.318) e liga-se ao O5 6 ms depois; o O7 (.436) recebe "full" do O5 (já ocupado pelo O10) e liga-se ao O4 em 30 ms; ninguém escolhe o outro cliente. Vídeo: O7 1 interrupção de 250 ms e 1 quadro perdido; O10 sem interrupções (1 quadro perdido, 1 congelado). Volta do O6 (14:42:39): os dois religam-se ao O6 e fecham as arestas dinâmicas; O7 1 interrupção de 118 ms, O10 nenhuma |
| P2 volta do O6 | 2026-12-13 | OK | ver a linha anterior; a troca de volta para o O6 não é make-before-break (a aresta dinâmica fecha logo), daí os 118 ms no O7 |
| P2 sair O6 | 2026-12-13 | OK | logs_testes/P2_sair. LEAVE do O6 (14:52:09.025): O10 liga-se ao O5 em 12 ms; O7 recebe "full" do O5 e liga-se ao O4 em 17 ms; nenhuma ilha. Vídeo: O7 1 interrupção de 129 ms, O10 1 de 20 ms, 0 perdas. Volta do O6 (14:52:50): arestas dinâmicas fechadas, topologia do ficheiro. Às 14:52:15 os dois clientes deram o link novo como "saturado" (73–78 % dos quadros, jitter 27 ms nos dois ao mesmo tempo, com servidores diferentes: paragem da VM, não do link); recuperou em 1 s, sem troca de rota |
| P2 freeze O6 | 2026-12-13 | OK (exercita a correção) | logs_testes/P2_freeze. Freeze às ~15:03:01; O7 e O10 detetam pelos probes em 3 s (15:03:04.24 / .27). O7: O4 e O5 recusam "full" (só detetam o O6 40 ms depois); com REPAIR_FULL_WAIT volta a tentar 0,5 s depois e liga-se ao O4 (sem a correção era a ilha com o O10). O10 liga-se ao O5 em 8 ms. Vídeo: O7 1 interrupção de 3,6 s (62 quadros), O10 3,05 s (61 quadros): o tempo de deteção, como no F1. Unfreeze (15:03:40): o O6 vê uma pausa de 39 s, perde as ligações (os outros já as tinham fechado) e começa a reparar-se, mas cancela 40 ms depois quando o O7 volta; O4 e O5 respondem "full" até os clientes fecharem as arestas dinâmicas e depois ligam-se eles ao O6 (regra do R6). Topologia do ficheiro de volta em 40 ms |
| P3 sem atraso | 2026-12-13 | DATA em 60 s: 1 | logs_testes/rto_latencia. Contagem no fio inconclusiva: o filtro do tcpdump só apanhou 1 segmento em 60 s nos dois casos (devia apanhar dezenas de ANNOUNCE), por isso não compara nada |
| P3 com 700 ms | 2026-12-13 | OK pelo comportamento | DATA em 60 s: 1 (ver acima). srtt O3–O5 de 0,9 ms para 1401 ms; a ligação de controlo nunca caiu (O3 "up" 530 s, nenhum "sem confirmação após 8 retransmissões"); os ANNOUNCE do O3 continuaram a chegar (candidatos com 0,9–1,5 s); as rotas fugiram do link (custo 707 ms). O RTO a aprender um RTT maior do que ele é verificado pelo teste unitário test_rto_learns_rtt_larger_than_rto, que passou na VM |
