# Erros detetados nos testes

Registo dos problemas encontrados ao testar o overlay. Para cada um: a condição de teste que o provocou, o que se observou, a causa e uma proposta de correção.

---

## Ambiente de teste

| | |
|---|---|
| Data | 2026-11-12, testes da Fase 2 no CORE |
| Topologia CORE | `topologias/topologia_ott.xml` (10 routers com OSPF, 5 switches, 1 servidor, 9 clientes) |
| Overlay | `configs/core_ott.json`: 10 nós, bootstrapper no n25 |
| Arranque | `sudo scripts/core.sh start` (todos os nós arrancados em cerca de 5 s) |
| Logs analisados | `logs/O*.log`, das 16:01 às 16:06 |

Vizinhos relevantes para os erros abaixo:

| Nó | Nó CORE | Vizinhos (ficheiro) |
|---|---|---|
| O4 | n7 | O2, O5, O6, O8 |
| O5 | n5 | O3, O4, O6, O9 |
| O6 | n2 | O4, O5, O7, O10 |
| O7 | n17 | O6 |
| O10 | n19 | O6 |

O7 e O10 dependem os dois **só** de O6.

---

## Erro 1: a reparação cria uma ilha desligada do resto do overlay

**Gravidade:** alta. Na Fase 5, os clientes da ilha ficam sem vídeo enquanto ela existir.

**Corrigido em `590e68d` e `5188e6a`:** a `NEIGHBOR_LIST` leva o grau de cada vizinho (`{id, ip, degree}`) e é reenviada logo que o grau de um vizinho muda. Na reparação, um candidato com grau <= 1 indicado só por vizinhos que já morreram fica para o fim e só é usado se nenhum outro aceitar. A questão relacionada (arestas dinâmicas) ficou resolvida com o erro 3.

### Condição de teste
Falha silenciosa de um nó que é o único vizinho de **dois ou mais** nós:
```bash
sudo scripts/core.sh freeze O6     # kill -STOP: o processo pára sem fechar as ligações TCP
```
Com esta topologia, O7 e O10 ficam os dois isolados ao mesmo tempo.

### O que se observou
O O10 detetou a falha primeiro, escolheu o O7 como melhor candidato e ligou-se a ele. Cerca de 200 ms depois, o O7 detetou a mesma falha. Como já tinha o O10 como vizinho, não se considerou isolado e não fez nada.

```
16:04:45.039 [O10] WARNING ligação a O6 perdida (sem resposta aos probes)
16:04:45.041 [O10] WARNING nó isolado: a iniciar a reparação
16:04:45.042 [O10] INFO reparação: 3 candidatos a medir (O4, O5, O7)
16:04:45.045 [O10] INFO reparação: HELLO a O7 (10.0.20.10), RTT 0.37 ms
16:04:45.051 [O10] INFO reparação concluída: ligado a O7
16:04:45.240 [O7] WARNING ligação a O6 perdida (sem resposta aos probes)
16:04:45.243 [O7] INFO perdi O6; vizinhos restantes: 1; sem aresta nova
```

Resultado: **{O7, O10} formam uma componente separada do overlay**, sem nenhum caminho até ao O1 (servidor). A situação manteve-se cerca de 45 s, até o O6 voltar.

### Causa
- A reparação ordena os candidatos só pelo RTT. O O7 tinha o RTT mais baixo (0,37 ms), mas o seu único vizinho era o próprio O6, o nó que falhou.
- A regra "só se cria uma aresta nova quando o nó fica isolado" (secção 5 do `fase2.md`) é avaliada por cada nó de forma independente. Dois nós isolados que se ligam um ao outro deixam de estar isolados, embora continuem desligados da rede.
- O resultado depende da ordem de deteção: se o O7 tivesse detetado primeiro, ter-se-ia ligado ao O10 (ou ao O4/O5) e o resultado podia ser diferente.

### Correção proposta
1. **Excluir os candidatos cuja lista de vizinhos conhecida só tem o nó que falhou** (ou, de forma mais geral, os que foram indicados apenas pelo vizinho que falhou e não têm outros vizinhos). Com isto, o O10 teria escolhido o O4 ou o O5.
2. Em alternativa, dar menor prioridade a esses candidatos em vez de os excluir: usam-se só se não houver mais nenhum.
3. A deteção completa da partição (o nó deixa de receber `ANNOUNCE` do servidor) só fica possível na Fase 3. Pode servir de segunda proteção: quem deixa de ter rota para o servidor volta a tentar a reparação.

### Questão relacionada (para decidir em grupo)
Depois de o O6 voltar, a aresta **dinâmica** O7–O10 continua ativa (O7 e O10 ficam com 2 vizinhos cada). Deve ser fechada quando os vizinhos estáticos voltam, para a topologia regressar à do ficheiro? Se ficar, a topologia vai acumulando arestas dinâmicas a cada falha.

```
16:06:16.241 [O7] INFO Estado de O7: 2 vizinhos (2 up), 1 estáticos
  O10 10.0.21.10 up dinâmico iniciada pelo vizinho há 91s fila=0
  O6 10.0.20.1 up estático iniciada pelo vizinho há 46s fila=0
```


### Reteste R6 no CORE (2026-11-25, `logs_testes/R6/`)
`crash O6`, seguido de `start O6` 11 s depois. O O7 e o O10 ficam isolados ao mesmo tempo (8 ms de diferença):
- O7: `O10 fica para o fim (grau <= 1…)` → HELLO a O4 → **ligado ao O4 em 15 ms**.
- O10: `O7 fica para o fim (grau <= 1…)` → HELLO a O5 → **ligado ao O5 em 32 ms**.
- **Não se formou ilha** (no T8, o O10 escolheu o O7). Nenhum voltou ao bootstrapper.
- Quando o O6 volta, o O4 e o O5 estão cheios e rejeitam-no (`full`); o O7 e o O10 fecham as arestas dinâmicas logo a seguir; O6–O4 e O6–O5 voltam **3,3 s** depois, na nova tentativa periódica. Topologia final igual à do ficheiro.
- Ver o erro 8: durante esses 3,3 s, {O6, O7, O10} ficaram desligados do resto.

---

## Erro 2: tempestade de ligações quando um nó parado volta

**Gravidade:** média. Agora acaba por estabilizar, mas na Fase 3 cada `up` e `down` vai provocar novos anúncios e mudanças de rota.

**Corrigido em `d54c608`:** handshake em 3 passos (`HELLO` -> `HELLO_ACK` -> `HELLO_CONFIRM`). Quem aceita só marca o vizinho `up` ao receber o `HELLO_CONFIRM`, no máximo `HELLO_TIMEOUT` depois; uma ligação que fecha ou expira antes disso é descartada em silêncio (DEBUG), sem `up` nem `down`. Um HELLO novo do mesmo vizinho substitui o que estava pendente. `listen()` com `LISTEN_BACKLOG = 8`. Em local, com O3 congelado 20 s, os `down` de O3 passaram de 11 para 3.

**Regressões do handshake em 3 passos, corrigidas em `b1c0384` e `c496e3b`:** (1) as ligações de entrada à espera do `HELLO_CONFIRM` não contavam para `X_MAX`, e vários HELLO quase simultâneos podiam ultrapassá-lo; passaram a contar. (2) Dois nós isolados ao mesmo tempo que se ligavam um ao outro: a tentativa de um falhava porque o HELLO do outro estava pendente, e ele voltava ao bootstrapper sem necessidade; a reparação passou a esperar (no máximo `HELLO_TIMEOUT`) que as ligações pendentes se resolvam antes de desistir. Ambas foram apanhadas por testes intermitentes.

**Corrigido também em `1f41b6d` (pausa do próprio nó):** se a verificação de vizinhos mortos chega com mais de `PAUSE_DETECT_SLACK` (1 s) de atraso, o nó não declara ninguém morto nessa ronda e dá a todos um novo `DEAD_TIMEOUT` (log "pausa local de X s detetada"). Com toda a VM parada 5 s, os `down` passaram de 12 para 0 e as reparações falsas de 6 para 0. Com um só nó congelado 20 s restam 4 `down`: 3 por "ligação fechada", porque os vizinhos, que não pararam, o declararam morto e fecharam as ligações (correto), e 1 de uma aresta dinâmica criada pela reparação e desfeita em menos de 0,5 s, quando o primeiro vizinho estático voltou.

### Condição de teste
Um nó parado durante vários segundos enquanto os vizinhos tentam ligar-se a ele, e que depois volta:
```bash
sudo scripts/core.sh freeze O6     # 16:04:42
# ~45 s depois
sudo scripts/core.sh unfreeze O6   # 16:05:30
```

### O que se observou
No primeiro segundo depois do `unfreeze`, o log do O6 mostra **35 ligações aceites, 37 ligações perdidas e 74 eventos `up` ou `down`**, quase todos em 80 ms. Há HELLOs rejeitados como duplicados, erros de escrita e contagens de vizinhos que sobem e descem:

```
16:05:30.003 [O6] WARNING ligação a O5 perdida (ligação fechada)
16:05:30.009 [O6] DEBUG evento: vizinho O5 up
16:05:30.012 [O6] DEBUG evento: vizinho O5 down (ligação fechada)
16:05:30.018 [O6] WARNING ligação a O4 perdida (erro de escrita)
16:05:30.025 [O6] INFO perdi O5; vizinhos restantes: 1; sem aresta nova
16:05:30.049 [O6] INFO HELLO de O10 rejeitado (duplicate)
...
16:05:40.087 [O6] INFO Estado de O6: 4 vizinhos (4 up), 4 estáticos
```

Às 16:05:40 o O6 tinha os 4 vizinhos ativos e todos os outros nós o viam como "up", ou seja, o estado final ficou correto.

### Causa
1. Enquanto o O6 estava parado, o O4, o O5, o O7 e o O10 continuaram a tentar ligar-se a ele a cada 5 s.
2. O kernel do n2 continua a funcionar com o processo parado: completa o handshake TCP e deixa as ligações na fila do `listen()`, à espera de um `accept()` que não chega. Quando a fila enche, as tentativas seguintes falham com `timed out`, o que aparece nos logs dos vizinhos.
3. Os vizinhos cujas ligações tinham entrado na fila enviaram HELLO, não receberam `HELLO_ACK` em 3 s (`HELLO_TIMEOUT`) e desistiram, fechando a ligação do lado deles.
4. Quando o O6 volta, aceita de uma vez todas as ligações da fila. Muitas já estão fechadas do outro lado, mas cada uma gera um `up` seguido de um `down` (`ligação fechada` ou `erro de escrita`). Algumas chegam enquanto já há uma ligação ativa ao mesmo vizinho e são rejeitadas como `duplicate`.

### Correção proposta
1. **Não gerar o evento `up` antes de o HELLO estar completo dos dois lados.** Uma ligação que fecha antes disso deve ser descartada em silêncio, sem `up`, `down` nem "perdi X".
2. Quando se aceita uma ligação, descartar os HELLO com mais de `HELLO_TIMEOUT` (o emissor já desistiu). Para isso o HELLO tem de levar o instante de envio, ou um número de tentativa.
3. Opcional: limitar a fila do `listen()` (por exemplo `listen(4)`) para reduzir o número de ligações velhas acumuladas.

---

# Erros detetados na segunda ronda (2026-11-16 e 2026-11-17)

Testes T1 a T10 de `resultados_testes_core.md`. Logs em `logs_testes/T<n>/` (os erros 3 e 4 estão em `logs_testes/T7a10/`).

**Confirmação dos erros 1 e 2:**
- **Erro 1:** no T8 (crash do O6), o O10 escolheu outra vez o O7 pelo RTT mais baixo. A ilha só não se formou porque o O7 detetou a falha 2 ms antes e se ligou ao O4. A causa continua no código.
- **Erro 2:** no T10, ao fazer `unfreeze`, o O6 teve 30 ligações perdidas e 4 HELLO rejeitados como `duplicate` em cerca de 1 s.

---

## Erro 3: as arestas dinâmicas ocupam o lugar dos vizinhos estáticos

**Gravidade:** alta. A topologia do ficheiro deixa de se repor. A cada falha acumulam-se arestas dinâmicas, e algumas arestas estáticas ficam bloqueadas sem limite de tempo.

**Corrigido em `d7bb43d`:** a aresta criada pela reparação leva `"dynamic": true` no HELLO e fica marcada nos dois lados. (a) Quem a criou fecha-a com LEAVE quando volta a ter um vizinho estático `up`. (b) Um nó cheio que recebe HELLO de um vizinho estático fecha uma aresta dinâmica para lhe dar lugar, se o outro lado tiver grau > 1 segundo o gossip; senão responde `full`.

**Ajustado em `ad022c0`:** a vaga só é cedida ao receber o `HELLO_CONFIRM` do vizinho estático. Durante o handshake o nó pode ter `X_MAX + 1` ligações; se o CONFIRM não chegar, a aresta dinâmica mantém-se.

### Condição de teste
Uma reparação liga um nó isolado a um candidato que fica com `X_MAX` (4) vizinhos. Depois volta um vizinho estático desse candidato:
```bash
sudo scripts/core.sh crash O4      # O8 isolado liga-se ao O5: O5 = O3, O6, O9, O8 (dinâmica)
sudo scripts/core.sh start O4      # o O4 quer voltar a ligar-se ao O5, que está cheio
```

### O que se observou
| Teste | Cheio | Por causa de | Bloqueou | Durante |
|---|---|---|---|---|
| T8 | O4 (O2, O5, O8, **O7 dinâmica**) | reparação do O7 | O6 → O4 | 61 s, até o O4 ir abaixo |
| T9 | O5 (O3, O6, O9, **O8 dinâmica**) | reparação do O8 | O4 → O5 | 62 s, até o O6 congelar |
| T10 | O5 (O3, O4, O9, **O8 dinâmica**) | a mesma | O6 → O5 | até ao fim dos logs |

```
16:45:00.351 [O5] INFO HELLO de O4 rejeitado (full)
16:45:05.360 [O5] INFO HELLO de O4 rejeitado (full)
... (a cada 5 s)
16:47:12.035 [O6] INFO Estado de O6: 3 vizinhos (3 up), 4 estáticos
```
Nas duas primeiras vezes, o bloqueio só acabou porque outra falha libertou uma vaga. No fim, falta a aresta estática O5–O6, e existem duas arestas que não estão no ficheiro: O7–O10 e O8–O5.

### Causa
- `X_MAX` conta todos os vizinhos por igual. Uma aresta dinâmica criada pela reparação fica com uma vaga que pertence a um vizinho do ficheiro.
- As arestas dinâmicas nunca são fechadas, nem quando os vizinhos estáticos voltam. É a questão em aberto do erro 1.

### Correção proposta
1. **Os vizinhos estáticos têm prioridade.** Quando chega um HELLO de um vizinho estático e o nó está cheio, fecha-se uma aresta dinâmica para lhe dar lugar, desde que o outro lado dessa aresta tenha mais vizinhos (para não o isolar).
2. **Fechar as arestas dinâmicas quando deixam de ser precisas:** um nó com uma aresta dinâmica fecha-a quando um vizinho estático seu volta a estar `up`.
3. Em alternativa, dar `X_MAX` só aos estáticos e um limite à parte para as dinâmicas (por exemplo +1). É mais simples, mas o grau dos nós cresce.


### Reteste R5 no CORE (2026-11-24, `logs_testes/R5/`)
`crash O4`, seguido de `start O4` 11 s depois:
- **Reparação:** 17:40:34.958, O8 isolado; mede O2, O5 e O6 e liga-se ao O5 (aresta dinâmica) em **7 ms**. O O5 fica cheio (O3, O6, O9, O8).
- **O O4 volta:** 17:40:45.806, `HELLO de O4 rejeitado (full)` no O5 (esperado: a aresta dinâmica é do O8, que tem grau 1, por isso não pode ser cedida). 10 ms depois, o O8 fica com o O4 `up` e fecha a aresta com `aresta dinâmica já não é precisa: vizinho estático de volta`; o O5 regista `O8 saiu`.
- **O5–O4** volta às 17:40:49.484, **3,7 s** depois da rejeição, por iniciativa do O5 (nova tentativa periódica).
- **Topologia final igual à do ficheiro**; antes, no T9, o O4 ficava bloqueado sem limite de tempo.
- Houve 3 pausas reais da VM durante o teste (2,4 a 2,6 s, 1,1 s e 1,3 s), todas detetadas como `pausa local`, sem `down` falsos.

---

## Erro 4: reparação falsa durante a tempestade, abandonada sem nada no log

**Gravidade:** baixa. É uma consequência do erro 2 e fica resolvido quando este for corrigido.

**Corrigido em `d54c608`:** com o handshake em 3 passos já não há `up`/`down` falsos; e a reparação cancelada escreve "reparação cancelada: <vizinho> voltou".

### O que se observou (T10)
No `unfreeze`, a contagem de vizinhos do O6 chegou a 0 a meio da tempestade. O O6 julgou-se isolado e começou uma reparação com 7 candidatos. Os vizinhos voltaram e a reparação parou sem escrever nada:
```
16:46:51.986 [O6] WARNING nó isolado: a iniciar a reparação
16:46:52.007 [O6] INFO reparação: 7 candidatos a medir (O10, O2, O3, O5, O7, O8, O9)
(sem mais nenhuma linha da reparação)
```

### Causa e correção
- Os `up` e `down` falsos do erro 2 levam a contagem de vizinhos a 0.
- `repair()` em `ott/repair.py` faz `return` em silêncio quando `_no_longer_needed()` é verdadeiro. Deve escrever, por exemplo, "reparação cancelada: vizinho X voltou".

---

## Erro 5: com jitter, o packet pair mede capacidade falsa

**Gravidade:** média. Põe custo a mais num link e faz o mesmo link ter custos diferentes em cada ponta.

- **Condição (T4):** 20 ms de atraso + 5 ms de jitter no link n13–n22, num link **sem** limite de largura de banda.
- **Observado:** O8→O4 com 2,9 a 4,3 Mbit/s; O4→O8 a descer de 58 para 7,7 Mbit/s. Cerca de +6,7 ms de custo vêm só da capacidade falsa.
- **Causa:** o netem atrasa e troca a ordem dos pacotes de forma aleatória. O intervalo entre os dois pacotes do par passa a ser ruído de alguns ms, e 1200 B em cerca de 3 ms dão cerca de 3 Mbit/s.
- **Correção:** descartar as estimativas em que o intervalo entre os pacotes do par é comparável ao RTTVAR, ou ignorar o termo de capacidade quando o RTTVAR é alto.
- **Primeira correção (`be09655`), insuficiente:** cada par com dispersão menor que `PAIR_RTTVAR_FACTOR` (2) × RTTVAR era descartado.
- **Reteste R2 no CORE (2026-11-24), nas mesmas condições do T4:** capacidade de **1,2 a 1,3 Mbit/s** nas duas pontas, em todas as leituras, e custo de cerca de 40 ms (esperava-se cerca de 25). Pior do que antes: a capacidade falsa somava cerca de 15 ms.
- **Causa:** viés de seleção. Sem limite de largura de banda, a dispersão é só ruído do jitter, entre 0 e cerca de 10 ms. O filtro deitava fora as dispersões pequenas e ficava só com as maiores (7 a 10 ms), e 1200 B × 8 / cerca de 7,5 ms ≈ 1,3 Mbit/s.
- **Corrigido de novo:** as dispersões de todos os pares são guardadas sem filtro, e a decisão é tomada sobre o conjunto: se a **mediana** das últimas 9 for menor que 2 × RTTVAR, a capacidade fica desconhecida (termo de largura de banda = 0). Com 5 ms de jitter, a mediana do ruído é de cerca de 3 ms, menor que os 6 a 10 ms do limiar; a 1 Mbit/s (T6) a dispersão é de 9,6 ms e o RTTVAR fica abaixo de 2,3 ms, e a medida mantém-se. **Confirmado no CORE (2026-11-24):** no R2, a capacidade ficou desconhecida (`-`) em todas as 20 leituras e o custo ficou entre 23 e 28 ms nas duas pontas (`logs_testes/R2/`); no R10, com 1 Mbps em n12–n19, a capacidade deu 0,9 a 1,0 Mbit/s nas duas pontas, com um custo de cerca de 23,5 ms (`logs_testes/R10/`). Limitação em `fase2.md`, secção 4.

---

## Erro 6: a estimativa da perda oscila muito

**Gravidade:** média para a Fase 3, porque faz as rotas mudar sem razão.

- **Condição (T5):** 10% de perda no link n12–n19. O CORE aplica-a nos dois sentidos, o que dá cerca de 19%.
- **Observado:** a perda real ficou em cerca de 20%: chegaram 36 a 45 respostas por cada 50 probes. Mas a perda mostrada variou entre **6,4% e 21,7%**, e o custo entre 9 e 24 ms.
- **Causa:** a janela tem 50 probes, mas os dos últimos 3 s (`DEAD_TIMEOUT`) não contam, o que deixa cerca de 35. Isso dá um desvio padrão de cerca de ±7 pontos.
- **Correção:** uma janela maior (por exemplo 150 probes, cerca de 30 s) ou uma média móvel da perda, como no SRTT. Na Fase 3, usar histerese na troca de rota.
- **Corrigido em `36a98a7`:** só entram na perda os probes com mais de `LOSS_EVAL_DELAY` (1 s), respondidos ou não (antes os respondidos recentes contavam e os perdidos recentes não, o que subestimava a perda); `LOSS_WINDOW` passou de 50 para 100. Com 20% de perda uniforme simulada, a estimativa fica em 20% ± 5 pontos em todas as janelas. A histerese fica para a Fase 3.
- **Reteste R3 no CORE (2026-11-24, 10% em n12–n19, `logs_testes/R3/`):** o enviesamento desapareceu. Média de **19,3%** (O10, 24 leituras) e **18,2%** (O6, 12 leituras), igual ao esperado (1 − 0,9² = 19%); no T5 as médias eram de 13 a 16%. A oscilação mantém-se: de 11,6 a 26,3%, com desvio padrão de 3,3 a 4,1 pontos, e o custo varia entre 13 e 28 ms. É o limite estatístico de uma janela de cerca de 95 probes (desvio binomial de 4,0 pontos), não um erro de cálculo. Para a reduzir: uma janela maior (`LOSS_WINDOW` de 250, cerca de 50 s, dá cerca de 2,5 pontos, mas reage mais devagar) ou a histerese da Fase 3.

---

## Erro 7: o custo reage muito ao RTTVAR quando a VM para

**Gravidade:** média para a Fase 3.

- **Observado (T1 às 19:46, T4 às 20:00:06):** picos em vários links ao mesmo tempo, sem perda e com cerca de 6 amostras em falta, sinal de que a VM parou cerca de 1 s. Um link com SRTT de 0,5 ms chegou a um custo de **91 ms**, com RTTVAR de 72 ms.
- **Causa:** `K_JITTER = 1` soma o RTTVAR inteiro ao custo, e um único RTT muito alto faz o RTTVAR disparar.
- **Correção:** limitar o termo do jitter (por exemplo, no máximo igual ao SRTT), suavizar o custo e usar histerese na troca de rota.
- **Corrigido em `9242567`:** o termo do jitter passa a ser `min(K_JITTER × RTTVAR, JITTER_CAP_MS)`, com `JITTER_CAP_MS = 20`. O caso do CORE (SRTT 0,5 ms, RTTVAR 72 ms) passa de 73 para 21 ms. A histerese fica para a Fase 3.
- **Reteste R4 no CORE (2026-11-24, os 10 nós congelados em paralelo durante 5 s, `logs_testes/R4/`):** todos detetaram `pausa local de 5,1 a 5,3 s`, sem nenhuma ligação perdida, nenhuma reparação e nenhuma religação; a topologia ficou igual à do ficheiro. O custo máximo foi de 29,5 ms (O4–O2: SRTT de 17 ms e RTTVAR de 33 ms, limitado a 20), contra 91 ms no T1, e voltou ao normal (cerca de 2 a 5 ms) nos 10 s seguintes. O SRTT ainda sobe com as amostras logo a seguir à pausa: fica para a Fase 3 (histerese) ou para descartar as amostras de RTT de uma pausa local.

---

## Erro 8: ilha temporária quando as arestas dinâmicas fecham antes de o vizinho estático estar ligado ao resto

**Gravidade:** média. Na Fase 5, os clientes da ilha ficam sem vídeo até `RECONNECT_INTERVAL` (5 s).

**Corrigido (2026-11-25) e confirmado no CORE (reteste R6b, `logs_testes/R6b/`):** quando o O6 volta (14:24:42.176, `full` no O4 e no O5), o O7 e o O10 fecham as arestas dinâmicas às 42.181 e 42.183, e o O4 e o O5 ligam-se ao O6 às **42.186 e 42.188**. A ilha durou **7 ms** (antes, 3,3 s). Topologia final igual à do ficheiro. Correção: `on_neighbor_down` chama logo `reconnect_static(exclude=<vizinho que saiu>)`. Quem perde um vizinho, e tem uma vaga livre, tenta de imediato os vizinhos estáticos em falta. O vizinho que acabou de cair não é tentado logo: num crash isso daria só um `Connection refused`, e num nó congelado acrescentava ligações velhas à fila do `listen()` (erro 2); para esse continua o ciclo de 5 s. Testes: `ReconnectOnDownTest` (sem rede) e `test_r6_full_node_reconnects_to_static_as_soon_as_dynamic_edge_leaves` (na VM).

- **Condição (R6):** `crash O6`; o O7 liga-se ao O4 e o O10 ao O5 (arestas dinâmicas, que enchem o O4 e o O5); depois `start O6`.
- **Observado:** às 14:12:41.42, o O6 é rejeitado (`full`) pelo O4 e pelo O5, mas liga-se ao O7 e ao O10. Estes veem um vizinho estático `up` e fecham logo as arestas dinâmicas. Durante **3,3 s** (até às 14:12:44.69), {O6, O7, O10} ficam desligados do resto do overlay, até a nova tentativa periódica do O4 e do O5 ao O6.
- **Causa:** `release_dynamic_edges()` fecha a aresta dinâmica assim que há **qualquer** vizinho estático `up`, mesmo que esse vizinho ainda não esteja ligado ao resto. E quem perde a aresta dinâmica (O4, O5) só volta a tentar os estáticos em falta no ciclo seguinte de 5 s.
- **Correção proposta:** quando um vizinho sai (LEAVE ou queda) e há vizinhos estáticos sem ligação, tentar ligar-lhes **de imediato**, sem esperar pelo `RECONNECT_INTERVAL`. Aqui, o O4 recebe `O7 saiu` e liga-se logo ao O6 (a vaga acabou de ficar livre): a ilha passa de 3,3 s para alguns ms. Na Fase 3, a deteção de partições pela ausência de `ANNOUNCE` serve de segunda proteção.

## Erro 9: um link congestionado é dado como morto

**Gravidade:** alta. A rota cai e volta em ciclo, e o vizinho sai do overlay, o que afeta tudo o que usa essa ligação (outros fluxos, anúncios, reparação).

**Corrigido (2026-12-10), por confirmar no CORE.**

- **Condição (teste do buffer na `topologia_ott_bw.xml`, `logs_testes/buffer/`):** o O9 vê o `O1/filmeA` pelo O4; `freeze O4`. Sem o O4, o único caminho do O1 até ao O5 é o link O3–O5, limitado a 1 Mbps, e o vídeo tem cerca de 1,46 Mbit/s.
- **Observado:** a fila do link enche e o SRTT do O3 visto pelo O5 sobe de 3 ms para 2118 ms. Às 15:40:39, as respostas aos probes atrasam-se mais de `DEAD_TIMEOUT` e o O5 declara o O3 morto ("sem resposta aos probes"), com o O3 vivo. O O3 faz o mesmo ao O5, porque os probes dele vão no sentido congestionado. A rota é removida, a fila esvazia, o O3 volta a "up" e a rota é reativada: o ciclo repetiu-se 3 vezes em 40 s. No O9: 34 interrupções (29,6 s sem vídeo) e 17 % de perda.
- **Causa:** a deteção de falhas só contava as respostas aos probes, que partilham a fila com o vídeo. Um link congestionado parecia um link cortado.
- **Correção:** qualquer coisa recebida do vizinho conta como sinal de vida: os pacotes de dados aceites (`LinkMetrics.record_data_bytes`) e as mensagens de controlo (`NeighborManager._on_channel_message`). `silent_for` usa o mais recente entre a última resposta a um probe e o último sinal de vida. Os probes continuam a ser a única fonte do RTT e da perda. Um nó parado (`kill -STOP`) ou um link cortado não manda nada, por isso continuam a ser detetados em `DEAD_TIMEOUT`; um crash continua a ser detetado de imediato pelo ICMP. Testes: `test_data_and_messages_are_signs_of_life` e `HeardTest`.
- **O que fica:** sem o O4, a rede não tem nenhum caminho com capacidade para o vídeo, por isso o vídeo continua degradado. A diferença é que a rota fica estável no único caminho que existe, em vez de cair e voltar.
- **Reteste:** repetir o teste (`topologia_ott_bw.xml`, `freeze` à Origem do O5 quando é o O4). Esperado: nenhum "O3 down" no log do O5 nem "O5 down" no do O3; a rota fica no O3; no O9, perda alta mas contínua, sem o ciclo de interrupções.

