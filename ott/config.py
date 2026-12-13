"""Parâmetros do overlay. Todos os valores configuráveis vivem aqui (nenhum número mágico no resto do código).

Unidades: tempos em segundos, salvo indicação em contrário; custos em milissegundos.
"""

# --- Protocolo ---
ANY_IP = "0.0.0.0"                # endereço de bind em todas as interfaces (por omissão, no CORE)
PROTOCOL_VERSION = 1             # versão incluída em todas as mensagens (campo "v" / byte de versão)
MAX_CONTROL_MSG = 1024 * 1024    # tamanho máximo de uma mensagem de controlo em TCP, em bytes (1 MB)
TTL = 16                         # TTL inicial dos pacotes de dados, em saltos
CONTROL_TRANSPORT = "udp"        # transporte de controlo por omissão do bootstrapper ("udp" ou "tcp"), que o comunica aos nós
CONTROL_TRANSPORTS = ("udp", "tcp")  # implementações disponíveis (ott/transport/)

# --- Portas ---
BOOTSTRAP_PORT = 4999            # UDP: bootstrapper (REGISTER -> NEIGHBORS)
CONTROL_PORT = 5000              # UDP (ou TCP, se o bootstrapper o pedir): controlo entre vizinhos (no UDP, só os HELLO)
DATA_PORT = 5001                 # UDP: plano de dados
PROBE_PORT = 5002                # UDP: probes (métricas e heartbeat)

# --- Arranque e vizinhos ---
BOOTSTRAP_RETRY_INTERVAL = 2.0   # s: intervalo entre tentativas de contactar o bootstrapper
BOOTSTRAP_REQUEST_TIMEOUT = 5.0  # s: tempo máximo à espera da resposta do bootstrapper (com repetições do REGISTER)
ACCEPT_RETRY_DELAY = 0.1         # s: espera depois de um erro em accept() do TCP (ex.: sem descritores livres)
HELLO_TIMEOUT = 3.0              # s: tempo máximo à espera de HELLO_ACK / HELLO_REJECT, e depois do HELLO_CONFIRM
LISTEN_BACKLOG = 8               # ligações: fila do listen() de controlo TCP (limita as ligações velhas acumuladas)
LEAVE_FLUSH_TIMEOUT = 1.0        # s: tempo máximo à espera que os LEAVE saiam antes de fechar as ligações
RECONNECT_INTERVAL = 5.0         # s: intervalo entre tentativas de ligar a vizinhos estáticos em falta
X_MAX = 4                        # nº máximo de vizinhos (acima disto, HELLO_REJECT)
SEND_QUEUE_MAX = 1000            # mensagens: fila de envio por vizinho, em voo incluídas (cheia = fecha a ligação)

# --- Transporte de controlo UDP (ott/transport/udp.py) ---
UDP_WINDOW = 32                  # mensagens: máximo em voo (sem ACK) por canal; também a janela de receção
UDP_RTO_INITIAL = 0.5            # s: RTO antes da primeira medição de RTT
UDP_RTO_MIN = 0.1                # s: RTO mínimo (o RTO é SRTT + 4 x RTTVAR, como no TCP)
UDP_RTO_MAX = 2.0                # s: RTO máximo, também depois de duplicar a cada retransmissão
UDP_MAX_RETRIES = 8              # retransmissões da mesma mensagem sem ACK antes de dar o canal como falhado (~10 s)
UDP_KEEPALIVE_INTERVAL = 0.2     # s: segmento vazio quando não há nada a enviar (o ICMP de um vizinho morto chega logo)
UDP_RECV_TIMEOUT = 0.5           # s: espera máxima das threads de receção antes de ver se devem parar
UDP_MAX_SEGMENT = 65507          # bytes: maior datagrama UDP possível (buffer de receção)
UDP_MAX_PAYLOAD = 65507 - 14     # bytes: maior mensagem de controlo (JSON) num segmento (o IP fragmenta acima do MTU)
UDP_HELLO_MEMORY = 30.0          # s: tempo durante o qual um HELLO repetido é reconhecido (não cria outro canal)
UDP_REQUEST_RETRY = 0.5          # s: intervalo entre repetições do REGISTER ao bootstrapper

# --- Métricas ---
PROBE_INTERVAL = 0.2             # s: intervalo entre probes enviados a cada vizinho
PROBE_MAX_SIZE = 2048            # bytes: tamanho máximo de um datagrama de probe recebido
PROBE_RECV_TIMEOUT = 0.5         # s: espera máxima da thread de receção antes de ver se deve parar
RTT_ALPHA = 0.125                # peso da nova medição na EWMA do RTT (adimensional)
RTTVAR_BETA = 0.25               # peso da nova medição na EWMA do desvio do RTT (adimensional)
LOSS_WINDOW = 100                # probes: janela usada para calcular a taxa de perda (~20 s)
LOSS_EVAL_DELAY = 1.0            # s: idade mínima de um probe para entrar na perda (respondido ou não)
DEAD_TIMEOUT = 3.0               # s: sem resposta a probes durante este tempo = vizinho morto
PAUSE_DETECT_SLACK = 1.0         # s: atraso da verificação de vizinhos acima do qual se assume que o próprio nó parou
K_JITTER = 1                     # peso do jitter (RTTVAR) no custo do link (adimensional)
JITTER_CAP_MS = 20               # ms: valor máximo do termo de jitter (uma pausa da VM fazia o RTTVAR disparar)
K_LOSS_MS = 100                  # ms: penalização por perda total no custo do link (10% de perda = +10 ms)
HOP_COST = 1.0                   # ms: custo fixo somado por salto (desempate por nº de saltos)
MIN_SAMPLES = 5                  # amostras de RTT necessárias antes de usar o custo medido
DEFAULT_LINK_COST = 50.0         # ms: custo conservador de um link ainda sem amostras suficientes
COST_MODE = "full"               # função de custo: "full" (completo), só latência ou só saltos (--cost-mode no nó)
COST_MODES = ("full", "latency", "hops")

# --- Largura de banda ---
BW_THRESHOLD = 0.8               # fração dos quadros esperados abaixo da qual um link ativo está saturado
BW_WINDOW = 3.0                  # s: janela da medição passiva (e tempo mínimo de receção antes de a avaliar)
BW_HOLD = 30.0                   # s: a largura de banda disponível medida num link saturado conta no custo durante este tempo
BW_CHECK_INTERVAL = 1.0          # s: período da avaliação passiva dos links ativos
W_BW_MS = 10                     # ms: penalização quando a capacidade é igual ao necessário (capacidade igual ao necessário = +10 ms)
BW_REQUIRED_MBPS = 2             # Mbps: largura de banda necessária usada no custo do link
PAIR_INTERVAL = 5.0              # s: intervalo entre packet pairs enviados a cada vizinho
PAIR_SIZE = 1200                 # bytes: tamanho total de cada probe do packet pair
PAIR_HISTORY = 9                 # pares: janela de dispersões usada para calcular a mediana da capacidade
PAIR_RTTVAR_FACTOR = 2           # mediana das dispersões < PAIR_RTTVAR_FACTOR × RTTVAR: capacidade desconhecida (ruído do jitter)

# --- Autorreparação ---
GOSSIP_INTERVAL = 5.0            # s: período de envio da NEIGHBOR_LIST a cada vizinho
CANDIDATE_EXPIRY = 60.0          # s: candidato (vizinho de um vizinho) sem atualização durante este tempo é removido
REPAIR_PROBES = 3                # probes: nº de probes usados para medir o RTT a cada candidato
REPAIR_TIMEOUT = 2.0             # s: espera máxima pelas respostas dos candidatos (medidos em paralelo;
                                 #    tolera candidatos com RTT até 2 s)
REPAIR_FULL_WAIT = 4.0           # s: se nenhum candidato seguro aceitar (cheios: ainda contam o nó que falhou),
                                 #    volta a tentá-los durante este tempo (DEAD_TIMEOUT + 1) antes de um suspeito
REPAIR_FULL_RETRY = 0.5          # s: intervalo entre essas novas tentativas
REPAIR_RETRY_INTERVAL = 5.0       # s: intervalo entre tentativas de reparação enquanto o nó estiver isolado

# --- Encaminhamento ---
ANNOUNCE_INTERVAL = 2.0          # s: período dos ANNOUNCE gerados por cada servidor
SERVER_EXPIRY = 6.0              # s: candidato sem atualização durante este tempo é removido
EXPIRY_CHECK_INTERVAL = 1.0      # s: período da verificação dos candidatos expirados
STABILIZATION_WINDOW = 0.2       # s: espera após um (epoch, seq) novo antes de mudar uma rota ativa
HYSTERESIS = 0.2                 # melhoria relativa mínima para mudar uma rota ativa (20%)
HYSTERESIS_ABS = 2.0             # ms: melhoria absoluta mínima para mudar uma rota ativa
MBB_TIMEOUT = 2.0                # s: make-before-break: prazo para chegarem dados pela Origem nova antes de largar a antiga
TREE_MARGIN = 0.3                # Extra adiado: custo extra relativo aceite para juntar a um ramo já ativo (30%)

# --- Ativação (soft state) ---
REFRESH_INTERVAL = 2.0           # s: período de renovação dos ACTIVATE enviados ao upstream
DEST_EXPIRY = 6.0                # s: destino sem ACTIVATE durante este tempo é removido

# --- Plano de dados ---
DATA_INTERVAL = 0.05             # s: intervalo entre pacotes de cada fluxo gerados pelo servidor (20/s, o ritmo do vídeo)
DATA_MAX_SIZE = 65507            # bytes: maior datagrama UDP possível (buffer de receção)
DATA_RECV_TIMEOUT = 0.5          # s: espera máxima da thread de receção antes de ver se deve parar
LOCAL_QUEUE_MAX = 100            # pacotes: fila de entrega ao cliente local (cheia = descarta o mais antigo)

# --- Cliente ---
CLIENT_BUFFER_FRAMES = 5         # quadros: tamanho do buffer de reprodução (~250 ms a 20 fps)
CLIENT_BUFFER_MAX = 10           # quadros: acima disto (rajada) larga os mais antigos até CLIENT_BUFFER_FRAMES (~500 ms)
SEQ_RESTART_GAP = 100            # quadros: um seq mais de 100 abaixo do último (5 s de vídeo) = servidor reiniciado
CLIENT_REFRESH_INTERVAL = 1.0    # s: atualização da lista de streams e das métricas na janela do cliente
QOE_JITTER_GAIN = 1 / 16         # peso de cada medição na média do jitter do cliente (o do RFC 3550, RTP)

# --- Diagnóstico ---
STATE_DUMP_INTERVAL = 10.0       # s: período de escrita do estado completo do nó no log
SNAPSHOT_DIR = "logs/estado"     # pasta dos ficheiros <ID>.json lidos pelo visualizador (ott.viewer)
SNAPSHOT_INTERVAL = 1.0          # s: período de escrita do estado do nó em JSON (só disco, nada na rede)
VIEWER_HISTORY = 60.0            # s: histórico do buffer dos clientes guardado pelo visualizador (gráfico)
SNAPSHOT_STALE = 3.0             # s: o visualizador mostra como "em baixo" um nó sem escrever há mais do que isto
VIEWER_PORT = 8080               # porta HTTP do visualizador (só localhost)
