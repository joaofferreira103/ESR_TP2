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

## Resultados

| Teste | Data | Resultado | Notas |
|---|---|---|---|
| P1 passo 1 (poda parcial) | | | |
| P1 passo 2 (poda de ramo) | | | |
| P1 passo 3 (sem clientes) | | | |
| P1 crash / freeze do cliente | | | |
| P2 crash O6 | | interrupção O7: / O10: | |
| P2 volta do O6 | | | |
| P2 sair O6 | | | |
| P2 freeze O6 | | | |
