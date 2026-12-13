# Testes da Fase 6 no CORE: make-before-break e largura de banda

Configuração: `configs/core_streaming.json` (O1 e O8 servidores; O7, O9 e O10 clientes sem janela), como na Fase 5.

Em cada terminal da VM, na raiz do projeto:

    c() { sudo CONFIG=configs/core_streaming.json bash scripts/core.sh "$@"; }

Visualizador, num terminal à parte, com o browser em http://localhost:8080 (a seta azul do O5 mostra a Origem em tempo real):

    python3 -m ott.viewer --config configs/core_streaming.json

## M1. Make-before-break (troca de Origem sem corte)

Topologia: `topologias/topologia_ott.xml` (sem limites). Botão verde, e depois:

    c start
    # esperar 10 s
    c cmd O9 "ver O1/filmeA"
    c cmd O5 rotas

Na rota `O1/filmeA` do O5, ver a Origem. No CORE, duplo clique no link entre o O5 (n5) e essa Origem: **n5–n9** se for o O3, **n2–n5** se for o O6. Pôr **Delay = 30 ms**.

    # esperar 15 s (o SRTT sobe aos poucos)
    c cmd O5 rotas
    grep -E "rota O1/filmeA|make-before-break" logs/O5.log | tail
    c cmd O5 dados
    c cmd O9 qoe

**Esperado:**
- No log do O5: `rota O1/filmeA: Origem O3 -> O4` (ou O6), o ACTIVATE à nova e, logo a seguir, `DEACTIVATE O1/filmeA -> O3 (make-before-break: chegaram dados pela Origem nova)`.
- `dados` do O5: alguns "repetidos (make-before-break)".
- `qoe` do O9: **0 interrupções** e perda de quadros 0 %.

Voltar a pôr Delay = 0: a rota volta à Origem antiga, também sem corte. Repetir os comandos.

**Failover com crash (S7):** fazer crash à Origem atual do O5 (`c cmd O5 rotas`). Resultado no CORE (2026-12-10, crash do O3): deteção pelo ICMP, troca para o O4 em 1 ms, ACTIVATE até ao O1 em 4 ms, 1 quadro perdido e 0 interrupções.

## F1. Failover com falha silenciosa (freeze)

Com `kill -STOP` não há ICMP: o nó parado não responde a nada e os vizinhos só o dão como morto ao fim de `DEAD_TIMEOUT` (3 s) sem resposta aos probes. É maior do que o buffer de 250 ms, por isso aqui o O9 tem de ter uma interrupção.

    c cmd O9 parar
    c cmd O9 "ver O1/filmeA"        # buffer cheio antes da falha
    c cmd O5 rotas | grep "O1/filmeA custo"
    c freeze O3                     # (a Origem que aparecer)
    # esperar 15 s
    c cmd O9 qoe
    grep -E "rota O1/filmeA|O3 down" logs/O5.log | tail -3
    c unfreeze O3

**Esperado:** 1 interrupção de cerca de 3 s (deteção) menos os 250 ms do buffer, ou seja, cerca de 2,8 s; no log do O5, `O3 down (sem resposta aos probes)` e a troca de Origem logo a seguir.

    c stop
    cp -r logs logs_testes/mbb

## B1. Largura de banda: o caminho curto mas estreito é evitado

Topologia: **`topologias/topologia_ott_bw.xml`**, igual à anterior exceto o link **n5–n9 (O3–O5) limitado a 1 Mbps**. O vídeo tem cerca de 1,46 Mbit/s (9,1 KB por quadro × 20 quadros/s), por isso não cabe nesse link. O caminho O1 → O3 → O5 é o mais curto em saltos e em latência.

Antes de começar, confirmar que o tráfego entre o O5 e o O3 passa mesmo por esse link (o primeiro salto deve ser 10.0.9.2), no terminal do n5:

    traceroute -n 10.0.15.1

### B1a. Custo completo (full)

    c start
    # esperar 60 s: a capacidade só é conhecida depois de vários packet pairs (um a cada 5 s)
    c cmd O5 metricas
    c cmd O5 rotas

**Esperado:** em `metricas`, a capacidade do O3 cerca de 1 Mbit/s e o custo cerca de 20 ms mais alto do que os outros links (10 ms × 2 Mbit/s necessários / 1 Mbit/s). A Origem do `O1/filmeA` no O5 **não** é o O3.

    c cmd O9 "ver O1/filmeA"
    # esperar 30 s
    c cmd O9 qoe
    c stop
    cp -r logs logs_testes/bw_full

**Esperado:** perda de quadros 0 %, sem interrupções.

### B1b. Só latência (para comparar)

    sudo COST_MODE=latency CONFIG=configs/core_streaming.json bash scripts/core.sh start
    grep "função de custo" logs/O5.log          # deve dizer latency
    # esperar 60 s
    c cmd O5 rotas                                # Origem do O1/filmeA: O3 (o caminho curto)
    c cmd O9 "ver O1/filmeA"
    # esperar 30 s
    c cmd O9 qoe
    grep "rota O1/filmeA" logs/O5.log
    c stop
    cp -r logs logs_testes/bw_latency

**Esperado:** com o vídeo a passar no link de 1 Mbps, muita perda de quadros e interrupções. Também é possível que a rota fuja do O3 só depois de a fila do link encher (o atraso sobe) e depois volte quando o atraso desce, ou seja, oscile. Isso também é um resultado: só com latência, a rota só reage depois do estrago.

**Corrigido depois do B1b:** o buffer do cliente passou a ter um máximo (`CLIENT_BUFFER_MAX`, 10 quadros). Ao repetir o B1b, o `qoe` deve mostrar "saltados" a subir depois de cada rajada e o buffer de volta a cerca de 5 quadros, em vez de 41.

**Erro 9 (encontrado no teste do buffer, `logs_testes/buffer/`):** na `topologia_ott_bw.xml`, com `freeze` do O4, o vídeo passou todo pelo link de 1 Mbps, a fila encheu e o O5 e o O3 deram-se como mortos um ao outro, em ciclo (34 interrupções). Corrigido: dados e mensagens de controlo contam como sinal de vida. Repetir o teste para confirmar (ver `docs/erros_testes.md`, erro 9).

## B2. Largura de banda disponível: medição passiva com tráfego cruzado

O packet pair mede a **capacidade** de um link, não o que sobra quando outro tráfego o ocupa. A medição passiva vê isso nos links ativos: cada nó conta os quadros que chegam de cada fluxo e, se chegarem menos de 80 % dos 20 por segundo esperados durante 3 s, dá o link como saturado e usa o débito recebido como largura de banda no custo (durante 30 s). Ver `decisoesTP.txt`, "Medição passiva".

Topologia: `topologias/topologia_ott.xml`. No CORE, duplo clique no link **n5–n9** (O3–O5) e pôr **Bandwidth = 10 Mbps** (10000000). **Nota (2026-12-13):** só com o n5–n9 limitado, o +2 ms tirou a rota do O3 para o O4; pôr também 10 Mbps no link por onde passa o O4–O5 (o primeiro salto de `traceroute -n 10.0.23.1` no n7: 10.0.7.1 = link n4–n5, 10.0.10.1 = link n5–n6) e carregar o link da Origem que aparecer. Assim o packet pair mede cerca de 10 Mbit/s (+2 ms no custo, a rota não deve mudar por isso), e cabe lá o vídeo (cerca de 1,5 Mbit/s). Confirmar o caminho no terminal do n5 (primeiro salto 10.0.9.2):

    traceroute -n 10.0.15.1

    c start
    # esperar 60 s (o packet pair precisa de vários pares)
    c cmd O9 "ver O1/filmeA"
    # esperar 15 s
    c cmd O5 rotas                       # a Origem do O1/filmeA deve ser o O3 (se não for, usar o link da Origem que aparecer)
    c cmd O5 metricas                    # O3: capacidade cerca de 10 Mbit/s, sem "disponível"

Noutro terminal, tráfego cruzado de 9,5 Mbit/s do O3 para o O5 durante 60 s, no mesmo sentido do vídeo (bloqueia até acabar):

    c trafego O3 O5 9.5 60

Enquanto corre:

    grep -E "saturado|recuperou|expirou|rota O1/filmeA|make-before" logs/O5.log | tail
    c cmd O5 metricas                    # O3: "disponível=... (saturado)" e o custo mais alto
    c cmd O9 qoe

**Esperado:**
- Em cerca de 3 a 4 s, no log do O5: `link O3 saturado: chegaram NN% dos quadros esperados; disponível X Mbit/s, custo Y ms`, com X abaixo de 1,5 e o custo cerca de 20 ms ou mais acima do anterior.
- No anúncio seguinte (até 2 s), `rota O1/filmeA: Origem O3 -> O4` (ou O6) e o DEACTIVATE ao O3 por make-before-break.
- No O9, alguma perda durante os segundos até à troca e depois vídeo normal.
- 30 s depois da troca, `link O3: a medição de saturação expirou`. Se o tráfego ainda estiver a correr, a rota pode voltar ao O3 e sair outra vez (limitação conhecida), a não ser que o atraso dos probes na fila cheia já mantenha o O3 caro.
- Depois de o tráfego acabar e a penalização expirar, a rota pode voltar ao O3.

    c stop
    cp -r logs logs_testes/bw_passiva

## Tabela para os resultados

| Teste | Origem do O5 | QoE do O9 (perda, interrupções) | Notas |
|---|---|---|---|
| M1 com 30 ms | O3 → O4 | 0 % perda, 0 interrupções | DEACTIVATE ao O3 22 ms depois do ACTIVATE; 1 repetido no total |
| M1 de volta a 0 ms | O4 → O3 | 0 % perda, 0 interrupções | DEACTIVATE 7 ms depois |
| S7 failover (crash O3) | O3 → O4 | 1 quadro perdido, 0 interrupções | deteção ICMP, troca em 1 ms |
| F1 failover (freeze) | O3 → O4 | 56 quadros perdidos (2,8 s), 1 interrupção de 3,2 s | deteção pelos probes (3 s), troca em 3 ms |
| B1a full | O4 (evita o O3) | 0 % perda, 0 interrupções | capacidade do O3 0,9 a 1,0 Mbit/s, custo cerca de 23 ms (os outros cerca de 2 ms) |
| B1b latency | O3 → O4 → O3 → O4 | 3 % perda, 4 interrupções (1,8 s no total) | a fila de 1 Mbps faz o atraso subir e a rota foge; quando a fila esvazia volta ao O3 e repete; buffer do cliente cresceu até 41 quadros (2 s de atraso) |
| B2 passiva (tráfego cruzado) | O3 → O4 (→ O6 → O4) | 0 % perda, 1 interrupção de 100 ms na troca | logs_testes/bw_passiva. 10 Mbps nos links n5–n9 e n4–n5 (só no n5–n9, o +2 ms do packet pair já tirava a rota do O3). "link O3 saturado: chegaram 68 %; disponível 1,00 Mbit/s, custo 39,5 ms" às 15:09:15.4; troca para o O4 0,6 s depois, com make-before-break (DEACTIVATE ao O3 42 ms depois). Expirou aos 30 s (15:09:46) com o tráfego ainda a correr: voltou ao O3 e saiu 6 s depois pelo atraso dos probes (limitação prevista). Depois do tráfego, a rota ativa ainda trocou O3/O4/O6 cerca de 15 vezes em 4 min (custos de 4 a 9 ms a variar mais do que a histerese absoluta de 2 ms na VM carregada), sempre com make-before-break: 2 interrupções de 150 ms, 1 quadro perdido |
