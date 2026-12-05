# Testes da Fase 5 (streaming) no CORE

Guia passo a passo para testar no CORE tudo o que é novo na Fase 5: servidor MJPEG, 2 servidores × 2 streams, árvore partilhada, cliente sem janela e com janela, troca de stream, métricas QoE, servidor reiniciado e perda de quadros.

Topologia: `topologias/topologia_ott.xml`, a mesma das fases anteriores. Configuração: `configs/core_streaming.json`:

| Nó | Nó do CORE | Papel |
|---|---|---|
| O1 | n16 | servidor: `O1/filmeA`, `O1/filmeB` |
| O8 | n22 | servidor: `O8/filmeC`, `O8/filmeD` |
| O7 | n17 | cliente sem janela (no teste S11, com janela) |
| O9 | n23 | cliente sem janela |
| O10 | n19 | cliente sem janela |
| O2 a O6 | | nós intermédios |

O O7 e o O10 estão os dois pendurados no O6: se virem a mesma stream, a partir do O6 a árvore tem de ser partilhada.

Os comandos `cmd` levam o comando entre aspas quando ele tem um argumento: `sudo scripts/core.sh cmd O7 "ver O1/filmeA"`.

Pode usar-se `CONFIG=configs/core_streaming.json` à frente de todos os comandos `core.sh`. Para escrever menos, exporta-se uma vez por terminal:

    export CONFIG=configs/core_streaming.json

O `sudo` não passa as variáveis por omissão. Por isso, nos comandos abaixo usa-se `sudo CONFIG=$CONFIG scripts/core.sh ...`.

## 0. Preparação (uma vez)

1. Na VM do CORE, confirmar que o código da Fase 5 e os vídeos estão lá: `git pull` no branch, ou a pasta partilhada. Os ficheiros `videos/filmeA.Mjpeg` a `videos/filmeD.Mjpeg` têm de existir.
2. Na raiz do projeto, confirmar as bibliotecas da janela (só são precisas para o teste S11):

       python3 -c "import tkinter, PIL; print('ok')"

3. Opcional: correr os testes unitários: `python3 -m unittest`.
4. Abrir `topologias/topologia_ott.xml` no CORE e carregar no botão verde. Confirmar que os links não têm atraso nem perda, porque os testes S9 e S10 mudam isso.

## 1. Arranque

    sudo CONFIG=$CONFIG scripts/core.sh start
    sudo CONFIG=$CONFIG scripts/core.sh status

Esperar cerca de 10 s, para chegarem os primeiros ANNOUNCE (um a cada 2 s). Opcional: noutro terminal, abrir o visualizador e acompanhar a árvore em http://localhost:8080:

    python3 -m ott.viewer --config configs/core_streaming.json

## 2. Testes

Para cada teste: o comando, o que se espera ver e o que apontar.

### S1. Os clientes conhecem as 4 streams

    sudo CONFIG=$CONFIG scripts/core.sh cmd O7 ver
    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 ver

**Esperado:** `streams disponíveis: O1/filmeA, O1/filmeB, O8/filmeC, O8/filmeD`.

### S2. Uma stream, um cliente

    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 "ver O1/filmeA"
    # esperar 10 s
    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 qoe
    sudo CONFIG=$CONFIG scripts/core.sh cmd O1 dados

**Esperado:**
- **No O9:** estado `a reproduzir`, perda 0 %, jitter de poucos ms, 1.º quadro em cerca de 250 a 350 ms, 0 interrupções.
- **No O1:** `O1/filmeA: gerados N`, com N a subir 20 por segundo, e nada do `O1/filmeB`.

**Apontar:** o tempo até ao 1.º quadro e o jitter.

### S3. Árvore partilhada (dois clientes na mesma stream)

    sudo CONFIG=$CONFIG scripts/core.sh cmd O7 "ver O1/filmeA"
    sudo CONFIG=$CONFIG scripts/core.sh cmd O10 "ver O1/filmeA"
    # esperar 10 s
    sudo CONFIG=$CONFIG scripts/core.sh cmd O6 rotas
    sudo CONFIG=$CONFIG scripts/core.sh cmd O6 dados

**Esperado:**
- **Rotas do O6:** a rota `O1/filmeA` tem `Destinos [O10, O7]`, ativa.
- **Dados do O6:** "reenviados" é cerca de **2 ×** "recebidos": o O6 recebe uma só cópia e replica-a.
- **Acima do O6:** cada nó do caminho até ao O1 continua a receber uma só cópia (`dados` com reenviados ≈ recebidos, a não ser no nó onde o ramo do O9 se separa).

**Apontar:** recebidos e reenviados do O6; a árvore (print do visualizador).

### S4. Dois servidores ao mesmo tempo

    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 "ver O8/filmeC"
    # esperar 10 s
    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 qoe
    sudo CONFIG=$CONFIG scripts/core.sh cmd O8 dados
    sudo CONFIG=$CONFIG scripts/core.sh cmd O1 dados

**Esperado:**
- **No O9:** largou o filmeA (o log do O9 tem "fim da sessão" com a QoE do filmeA) e reproduz o filmeC com perda 0 %.
- **No O8:** gera o `O8/filmeC`.
- **No O1:** continua a gerar o filmeA (para o O7 e o O10), mas não o filmeB.

### S5. Sem clientes não há tráfego

    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 parar
    sudo CONFIG=$CONFIG scripts/core.sh cmd O8 dados
    # esperar 5 s
    sudo CONFIG=$CONFIG scripts/core.sh cmd O8 dados

**Esperado:** "gerados" do `O8/filmeC` igual nas duas leituras: o servidor parou porque o fluxo ficou sem Destinos. O `parar` envia um DEACTIVATE, por isso deve ser imediato e não esperar pela expiração.

### S6. Troca de stream sem afetar os outros clientes

    sudo CONFIG=$CONFIG scripts/core.sh cmd O10 "ver O1/filmeB"
    # esperar 10 s
    sudo CONFIG=$CONFIG scripts/core.sh cmd O10 qoe
    sudo CONFIG=$CONFIG scripts/core.sh cmd O7 qoe

**Esperado:**
- **No O10:** reproduz o filmeB, com o tempo até ao 1.º quadro da sessão nova.
- **No O7:** continua com o filmeA, **sem nenhuma interrupção**: o ramo do O7 não foi tocado.
- **No O6:** passa a ter o filmeA para o O7 e o filmeB para o O10.

### S7. Falha de um nó intermédio (crash)

Preparação: pôr o O9 a ver o filmeA e descobrir por onde ele chega.

    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 "ver O1/filmeA"
    sudo CONFIG=$CONFIG scripts/core.sh cmd O5 rotas

Na rota `O1/filmeA` do O5, ver qual é a Origem: O3, O4 ou O6. Fazer crash a esse nó, por exemplo:

    sudo CONFIG=$CONFIG scripts/core.sh crash O3
    # esperar 15 s
    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 qoe
    sudo CONFIG=$CONFIG scripts/core.sh cmd O5 rotas
    sudo CONFIG=$CONFIG scripts/core.sh start O3

**Esperado:** o vídeo para e volta por outro caminho, e a Origem do O5 muda. No `qoe` do O9 aparece **1 interrupção**.

**Apontar:** a duração da interrupção. Ainda não há failover rápido (é da Fase 6), por isso espera-se vários segundos: a deteção da queda, mais o ANNOUNCE seguinte (até 2 s), mais o novo ACTIVATE. Este número é a referência para comparar depois com a Fase 6.

### S8. Servidor reiniciado

    sudo CONFIG=$CONFIG scripts/core.sh crash O1
    # esperar 5 s
    sudo CONFIG=$CONFIG scripts/core.sh start O1
    # esperar 15 s
    sudo CONFIG=$CONFIG scripts/core.sh cmd O7 qoe
    grep "servidor reiniciado" logs/O7.log logs/O9.log

**Esperado:**
- No log dos clientes do O1 (O7 e O9) aparece `servidor reiniciado, a contagem recomeça`.
- O vídeo volta sozinho, sem ser preciso voltar a fazer `ver`.
- No `qoe` aparece uma interrupção de cerca de 5 s mais o arranque do O1.

### S9. Perda num link: um pacote perdido faz perder o quadro inteiro (V3)

No CORE, fazer duplo clique no link **n23–n5** (O9–O5) e pôr **Loss = 5 %**. É o único link do O9, por isso a rota não pode fugir dele. O O9 continua a ver o `O1/filmeA`.

    # esperar 30 s
    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 qoe

**Esperado:**
- Perda de quadros bem acima de 5 %. Cada quadro tem cerca de 9 KB, ou seja, cerca de 7 fragmentos IP. Se o CORE aplicar a perda uma vez a cada pacote no sentido dos dados, espera-se cerca de 1 − 0,95^7 ≈ **30 %**.
- "Congelados" a subir.
- Talvez algumas interrupções curtas.

**Apontar:** a perda %, os congelados e as interrupções. É o valor para o relatório sobre a limitação da V3.

No fim, voltar a pôr Loss = 0.

### S10. Atraso e jitter num link

No mesmo link n23–n5: Delay = 20 ms, Jitter = 10 ms.

    # esperar 30 s
    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 "ver O1/filmeB"
    # esperar 10 s
    sudo CONFIG=$CONFIG scripts/core.sh cmd O9 qoe

**Esperado:**
- Jitter de vários ms, bem acima dos valores do S2.
- 1.º quadro mais tarde (mais cerca de 20 ms).
- Poucas ou nenhumas interrupções: o buffer de 250 ms absorve o jitter.

No fim, voltar a pôr Delay = 0 e Jitter = 0.

### S11. Janela num nó do CORE

1. Tirar o O7 do `core.sh`, para libertar as portas no n17:

       sudo CONFIG=$CONFIG scripts/core.sh stop O7

2. Num terminal **normal** da VM (não de um nó), deixar o root (o CORE) abrir janelas no ecrã, e ver o nome do ecrã:

       xhost +local:root
       echo $DISPLAY

3. No CORE, fazer duplo clique no **n17** para abrir o terminal do nó, e correr (com o DISPLAY do passo 2, normalmente `:0`):

       cd <raiz do projeto>
       DISPLAY=:0 python3 -m ott.node O7 10.0.24.11 --client

4. Na janela, a lista deve mostrar as 4 streams. Escolher `O1/filmeA` → **Ver**. Deve aparecer o vídeo com "filmeA" e o número do quadro no canto, e por baixo a linha de QoE.
5. Trocar para `O8/filmeD`: imagem espelhada e com as cores invertidas.
6. **Parar** e, depois, fechar a janela: o nó termina ("terminado" no terminal).

Se a janela não abrir: copiar a mensagem de erro. O nó explica o que falta (DISPLAY, ou o Tkinter ou o Pillow).

### S12. Cliente sem ecrã dá erro claro

No mesmo terminal do n17:

    env -u DISPLAY python3 -m ott.node O7 10.0.24.11 --client

**Esperado:** a mensagem `--client: não foi possível abrir a janela (...). Sem ecrã: usar --client --no-gui, ...`, e o nó não arranca.

## 3. Fim

    sudo CONFIG=$CONFIG scripts/core.sh stop
    cp -r logs logs_streaming

A pasta `logs_streaming/` guarda os logs de todos os nós (QoE a cada 10 s e "fim da sessão" de cada stream) para o relatório. Copiar também as respostas dos `qoe` e dos `dados`, que ficam em `logs/<ID>.out`.

## Tabela para os resultados

| Teste | Resultado | Valores (1.º quadro, perda, jitter, interrupções) | OK? |
|---|---|---|---|
| S1 4 streams | | | |
| S2 1 cliente | | | |
| S3 árvore partilhada | | recebidos / reenviados no O6: | |
| S4 2 servidores | | | |
| S5 sem clientes | | | |
| S6 troca de stream | | | |
| S7 crash intermédio | | duração da interrupção: | |
| S8 servidor reiniciado | | duração da interrupção: | |
| S9 perda 5 % | | perda de quadros: | |
| S10 atraso + jitter | | jitter: | |
| S11 janela | | | |
| S12 sem ecrã | | | |
