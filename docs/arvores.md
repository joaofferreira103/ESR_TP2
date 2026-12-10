# Árvores de distribuição (Fases 3 e 4, plano de controlo)

Este documento descreve como se formam e se mantêm as árvores de distribuição: o que já existia, o que foi acrescentado, as decisões tomadas (A1 a A14) e como testar. O código está em `ott/routing.py`, e os testes em `tests/test_routing.py` (flooding) e `tests/test_tree.py` (árvore).

## 1. Ponto de partida

O commit `b34306c` (início da Fase 3) já tinha a parte do **ANNOUNCE**:

- `parse_announce`, que valida o anúncio.
- `RoutingTable.on_announce`, com o flooding por rondas (epoch, seq). Guarda sempre a cópia de cada vizinho e só reenvia se o anúncio do próprio nó mudar.
- A escolha da Origem: o candidato de menor custo, ignorando os que têm `via` igual a este nó.
- `on_neighbor_down`, `expire` e `current_announces`, que já existiam mas ainda não estavam ligados à rede.
- `RoutingService`, com o envio periódico do servidor e a receção e o reenvio de anúncios.

Faltavam a árvore propriamente dita (ativação, Destinos, Estado), as regras para trocar de Origem num fluxo ativo (histerese e janela de estabilização), o PING, e a ligação aos eventos dos vizinhos e às tarefas periódicas.

## 2. Como funciona

### 2.1 Rotas (o que já havia, agora ligado à rede)

1. **Anúncios.** O servidor envia um ANNOUNCE de 2 em 2 s (`ANNOUNCE_INTERVAL`).
2. **Rota por fluxo.** Cada nó soma o custo do link por onde o anúncio chegou e guarda o candidato. Depois escolhe uma Origem por fluxo (`servidor/stream`) e reenvia o seu próprio anúncio se ele mudou.
3. **Vizinho novo.** Quando um vizinho fica "up", recebe logo os anúncios atuais (`current_announces`). Fica com rotas em milissegundos, sem esperar pela ronda seguinte.
4. **Vizinho que cai.** Os candidatos dele são apagados e as Origens recalculadas de imediato.
5. **Expiração.** De 1 em 1 s (`EXPIRY_CHECK_INTERVAL`), apagam-se os candidatos sem atualização há mais de 6 s (`SERVER_EXPIRY`).

### 2.2 Árvore (novo)

As rotas começam **inativas**: um nó sabe por onde chegar ao servidor, mas não recebe nada.

Exemplo no cenário 2, com O5 e O6 como clientes e Origens O2←O1, O3←O2, O4←O2, O5←O3 e O6←O4:

```
O5: ativar O1/filmeA     -> Destinos(O5) = {local}, O5 ativa;       ACTIVATE -> O3
O3: recebe ACTIVATE (O5) -> Destinos(O3) = {O5},    O3 fica ativa;  ACTIVATE -> O2
O2: recebe ACTIVATE (O3) -> Destinos(O2) = {O3},    O2 fica ativa;  ACTIVATE -> O1
O1: recebe ACTIVATE (O2) -> Destinos(O1) = {O2},    O1 fica ativa   (é o servidor: para aqui)

O6: ativar O1/filmeA     -> ... ACTIVATE -> O4 -> O2
O2: recebe ACTIVATE (O4) -> Destinos(O2) = {O3, O4}: o O2 JÁ estava ativo, não envia nada ao O1
```

A árvore é o conjunto das arestas (nó → Destino):

```
O1 -> O2 -> O3 -> O5
         -> O4 -> O6
```

O fluxo atravessa cada ligação uma única vez, e o O2 replica-o para os dois ramos.

**Soft state:**

- De 2 em 2 s (`REFRESH_INTERVAL`), cada nó com o fluxo ativo envia um ACTIVATE à sua Origem. É uma renovação, que não se propaga mais acima.
- Um Destino sem renovação durante 6 s (`DEST_EXPIRY`) é removido.
- Quando um fluxo fica sem Destinos, passa a inativo e o nó envia DEACTIVATE à Origem. A poda sobe até ao primeiro nó que ainda tem outros Destinos.
- Um vizinho que cai sai de imediato dos Destinos.

**Mudança de Origem num fluxo ativo:** o nó envia ACTIVATE à nova Origem e DEACTIVATE à antiga.

**PING:** no servidor, `ping O1/filmeA` envia um PING aos Destinos do fluxo.

- Cada nó só o aceita se vier da sua Origem (RPF). Acrescenta-se ao `path`, decrementa o TTL e reenvia aos seus Destinos.
- Cada passo fica no log. Quando o PING chega a um nó com cliente local, o log mostra o caminho completo, por exemplo `PING O1/filmeA #1 chegou ao cliente local: caminho O1 > O2 > O3 > O5`.

### 2.3 Comandos novos no nó

| Comando | O que faz |
|---|---|
| `rotas` | Rotas (custo, saltos, Origem, Destinos com o tempo até expirar, Estado) e candidatos por servidor |
| `ativar <fluxo>` | O cliente local pede o fluxo. Fica pedido mesmo sem rota e ativa quando a rota aparecer |
| `desativar <fluxo>` | O cliente local larga o fluxo |
| `ping <fluxo>` | Só no servidor: PING pela árvore ativa |

No CORE, os comandos enviam-se com `sudo scripts/core.sh cmd O5 "ativar O1/filmeA"`. A configuração `configs/core_arvores.json` é a `core_ott.json` com o O1 como servidor de `filmeA` e `filmeB`.

## 3. Decisões

**A1. Continuar sobre a `RoutingTable` em vez de escrever outro módulo.**
A divisão em "tabela pura + serviço" do João é a mesma de `ott.metrics` (`LinkMetrics` + `ProbeService`). As regras da árvore testam-se sem rede, com relógio passado à mão. Destinos e Estado ficam na mesma entrada da rota, como na tabela de rotas de `decisoesTP.txt`.

**A2. A tabela não envia: deixa as mensagens numa caixa de saída (`take_actions`).**
As regras da árvore geram ACTIVATE/DEACTIVATE a meio de uma decisão, por exemplo numa troca de Origem. A regra de concorrência do projeto proíbe I/O com o lock global adquirido. Assim, o serviço:

1. altera a tabela com o lock;
2. tira as ações da caixa;
3. larga o lock e envia.

Alternativa rejeitada: cada método devolver as suas mensagens. Obrigava a mudar todos os tipos de retorno e a juntar resultados em cadeias de chamadas (`on_neighbor_down` → `_recompute` → `_remove_route`).

**A3. O servidor tem uma rota por stream, com `upstream = None`.**
O servidor é a raiz da árvore. Com uma rota, o ACTIVATE que lhe chega usa o mesmo código dos outros nós (Destinos, Estado, expiração), e o campo `active` do seu anúncio passa a ser verdadeiro. A rota sem Origem serve também para saber quem pode gerar PING: `ping_targets(fluxo, None)` só passa o RPF onde a Origem é `None`, ou seja, no servidor.

**A4. Um ACTIVATE vindo da própria Origem do fluxo é recusado.**
Só acontece durante uma transição de rotas, em que A tem Origem B e B passou a ter Origem A. Aceitar fechava um ciclo A↔B que se renovaria sozinho. Recusado, o B continua a renovar, e a ronda seguinte desfaz a situação.

**A5. Um vizinho que está nos Destinos de um fluxo nunca é escolhido como Origem desse fluxo.**
É uma das três condições de ausência de ciclos de `decisoesTP.txt`, que ainda não estava no código. Sem ela, um nó podia escolher como Origem quem está a receber o fluxo dele.

**A6. O ACTIVATE não leva TTL (alteração ao que estava em `decisoesTP.txt`).**
Um ACTIVATE só vai um salto. Um nó só envia um ACTIVATE "novo" à Origem quando o fluxo passa de inativo a ativo. Por isso, uma cadeia de ativações, mesmo num ciclo transitório, para no primeiro nó que já está ativo, e um TTL não limitaria nada que já não termine.

O risco real é outro: um ciclo de Destinos formado durante uma transição, que se mantém com as renovações. Esse é desfeito pela ronda seguinte, através de A4, de A5 e de "via == eu". O PING e os dados mantêm o TTL, porque esses sim reenviam-se em cadeia.

**A7. Renovação de 2 s e expiração de 6 s.**
É a mesma proporção dos anúncios (2 s e 6 s): tolera a perda de 2 renovações seguidas. Cada nó renova a sua Origem de forma independente, como estava decidido, por isso o custo é de uma mensagem por fluxo ativo e por aresta da árvore a cada 2 s, qualquer que seja o tamanho da árvore.

**A8. Ao trocar de Origem, ACTIVATE à nova e DEACTIVATE à antiga, de imediato.**
A alternativa era deixar a antiga expirar sozinha, o que dava um "make-before-break" gratuito de 6 s. Foi rejeitada porque, durante esses 6 s:

- a Origem antiga continua a mandar o fluxo, gastando largura de banda;
- a Origem antiga mantém este nó nos seus Destinos, o que, pela regra A5, a impede de o escolher como Origem e atrasa a convergência.

O make-before-break verdadeiro, em que o nó só larga a Origem antiga quando chega o primeiro pacote da nova, precisa do plano de dados. Fica para a Fase 6. Por agora, a ordem já é a certa: primeiro o ACTIVATE, depois o DEACTIVATE.

**A9. Histerese: relativa (20%) E absoluta (2 ms), só em fluxos ativos com a Origem ainda válida.**
Rotas inativas seguem sempre o melhor candidato, porque mudar não custa nada.

Numa rota ativa compara-se o custo atual pela Origem atual (o candidato dela, atualizado em cada ronda) com o do melhor candidato. Comparar com o custo guardado na rota estaria errado: esse pode já estar ultrapassado.

O nó anuncia o custo pela Origem que realmente usa, mesmo que haja uma melhor. Assim, o argumento da ausência de ciclos ("o custo desce sempre a caminho do servidor") continua válido.

Os limiares estão em `improves_enough`:

- 15% de melhoria não chega;
- 1,5 ms não chega, mesmo que seja 50%;
- é preciso ter as duas condições.

**A10. Janela de estabilização (200 ms), contada a partir da primeira cópia de uma ronda nova.**
Nesse intervalo, uma rota ativa não troca de Origem: a melhor cópia pode ainda vir a caminho. Em vez de uma tarefa periódica, o nó marca uma reavaliação de uma só vez (`Scheduler.call_later`, novo), exatamente no fim da janela. A tabela regista quais servidores têm trocas adiadas (`deferred`, `recheck`), e o serviço evita marcar duas reavaliações para o mesmo servidor.

**A11. Failover imediato, sem janela nem histerese.**
A Origem atual deixa de ser válida quando:

- cai;
- deixa de anunciar a stream;
- passa a ter `via` igual a este nó.

Em qualquer destes casos, o nó troca logo para o melhor candidato válido e ativa-o. Isto cumpre já, no plano de controlo, o "failover rápido" da Fase 6. A medição do tempo de recuperação do vídeo fica para quando houver dados.

**A12. Cliente local como Destino `local`, sem expiração, e com pedidos que persistem.**
O cliente é o próprio nó. Não tem renovações de rede, por isso só sai com `desativar`. O conjunto `wanted` guarda os pedidos. Se a rota desaparecer (partição, servidor reiniciado), o pedido mantém-se e o fluxo volta a ativar-se sozinho quando reaparecer um ANNOUNCE. É o comportamento que o cliente da Fase 5 vai precisar; os comandos do terminal permitem já testar a árvore no CORE.

**A13. PING pelo canal de controlo, a acumular o caminho na mensagem.**
`decisoesTP.txt` admitia acumular o caminho, por ser só diagnóstico. O caminho fica também no log de cada salto, como estava previsto.

Vai pelo controlo (TCP) porque o plano de dados ainda não existe. A verificação RPF e o TTL já são os que os dados vão usar. Quando houver plano de dados, o PING pode passar para UDP, para testar o caminho real dos pacotes.

**A14. Rota que desaparece com o fluxo ativo: DEACTIVATE à Origem antiga, e os Destinos perdem-se.**
Guardar os Destinos sem rota obrigava a decidir o que fazer com eles quando a rota voltasse, possivelmente por outro vizinho. Não é preciso: os Destinos continuam a renovar de 2 em 2 s e voltam a entrar sozinhos. É a vantagem do soft state.

## 4. Mensagens

```
ACTIVATE   {"flow"}                                     # um salto: pedir ou renovar o fluxo
DEACTIVATE {"flow"}                                     # otimização: largar sem esperar pela expiração
PING       {"server", "flow", "ping_id", "ttl", "path"}
```

## 5. Testes

`tests/test_tree.py` tem 45 testes. A rede simulada (`TreeNetwork`) entrega os ANNOUNCE e as ações entre tabelas, sem sockets. Os testes cobrem:

- **Formação** no cenário 2: um cliente ativa o caminho todo; o segundo cliente junta-se ao ramo já ativo, e o O1 recebe só um ACTIVATE; cada nó tem um único pai, que é a sua Origem; poda até à junção; árvore toda inativa quando sai o último cliente.
- **Soft state:** a renovação vai só à própria Origem; um Destino expira aos 6 s ou é prolongado por uma renovação; o cliente local não expira; um vizinho que cai sai dos Destinos.
- **Regras:** ACTIVATE sem rota ou vindo da Origem é recusado; o servidor não propaga; um Destino nunca é Origem; um pedido local feito antes da rota ativa-a quando ela aparece e sobrevive à perda da rota.
- **Histerese:** limiares; melhoria pequena mantém a Origem; melhoria grande troca, com ACTIVATE antes de DEACTIVATE; o anúncio leva o custo real; uma rota inativa segue qualquer melhoria; a janela adia a troca e a reavaliação conclui-a; failover imediato; uma Origem que passa a usar este nó é largada de imediato.
- **PING:** segue a árvore até aos dois clientes com o caminho certo; RPF; TTL; só o servidor o gera.
- **Serviço:** mensagens reais com um `NeighborManager` falso.
- **Integração:** 3 testes com nós reais (TCP e probes em 127.0.0.4x): árvore e PING de ponta a ponta, vizinho novo com rotas sem esperar pela ronda, ramo que cai e é podado até ao servidor. **Só correm na VM** (no Mac dão Errno 55).

Os testes foram validados com mutações: desligar a histerese ou o filtro dos Destinos faz falhar os testes respetivos.

```
python3 -m unittest tests.test_tree tests.test_routing -v
```

## 6. Como testar no CORE (proposta R11)

```
CONFIG=configs/core_arvores.json sudo -E scripts/core.sh start
sudo scripts/core.sh cmd O7 "ativar O1/filmeA"
sudo scripts/core.sh cmd O9 "ativar O1/filmeA"
sudo scripts/core.sh cmd O1 rotas                 # Destinos do O1
sudo scripts/core.sh cmd O1 "ping O1/filmeA"
grep "PING" logs/O*.log                           # caminho até ao O7 e ao O9
sudo scripts/core.sh crash O6                     # falha num ramo: failover e poda
grep -E "Origem|Destino|ACTIVATE|DEACTIVATE" logs/O*.log
```

Verifica-se que:

- cada nó tem um único pai, que é a sua Origem;
- o ramo comum dos dois clientes só é pedido uma vez;
- depois do crash, o O7 volta a receber o PING por outro caminho.

## 7. O que falta e questões em aberto

- **Plano de dados (Fase 4):** encaminhar os pacotes UDP pelos Destinos, com RPF pelo ID do emissor e TTL. Usa diretamente `routes[fluxo]["destinations"]` e `["upstream"]`.
- **Make-before-break com dados (Fase 6): feito.** Quando uma rota ativa troca de Origem e a antiga continua válida (troca pela histerese), o nó envia o ACTIVATE à nova e guarda a antiga em `RoutingTable.switching`. Enquanto a troca não termina, o RPF aceita pacotes das duas Origens, e os repetidos (seq já visto) são descartados (contador "repetidos" no comando `dados`). O primeiro pacote que chega pela nova termina a troca: só então sai o DEACTIVATE à antiga. Se não chegar nenhum pacote em `MBB_TIMEOUT` (2 s), a antiga é largada na mesma. Num failover (a Origem antiga morreu ou deixou de ser válida, por exemplo passou a ter via = este nó) não há nada a manter, e o DEACTIVATE sai logo, como antes. A troca também termina se a Origem antiga cair, se nos pedir o fluxo (passou a recebê-lo por nós) ou se o fluxo ficar sem Destinos.
- **Oscilação da perda (erro 6, R3).** O custo de um link com 20% de perda oscila entre 13 e 28 ms. Com uma alternativa de cerca de 20 ms, 28 contra 20 passa a histerese (28 × 0,8 = 22,4 > 20), e 13 contra 20 também, no sentido contrário. Uma rota ativa pode, portanto, trocar de um lado para o outro à escala da janela de perda. Ainda não foi visto no CORE. O R11 com perda num dos ramos dirá se é preciso aumentar `LOSS_WINDOW` ou suavizar o custo, que é a decisão que ficou em aberto.
- **Partições (erro 1):** um nó do lado errado de uma partição só esquece o servidor ao fim de `SERVER_EXPIRY` (6 s). Até lá, os clientes desse lado têm uma rota que não leva a lado nenhum.
- **Otimização da árvore (`TREE_MARGIN`):** continua adiada, como estava decidido. Os ganchos (`active` por stream nos anúncios) já passam a ter o valor real.
