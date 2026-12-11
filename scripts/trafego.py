"""Tráfego cruzado UDP a um ritmo fixo, para testar a medição passiva da largura de banda no CORE.

Ocupa parte de um link com tráfego que não é do overlay: o packet pair continua a medir a capacidade
do link, mas a largura de banda que sobra para o vídeo é menor. Só biblioteca padrão.

Uso: python3 scripts/trafego.py <ip_destino> <Mbit/s> [segundos]   (por omissão 60 s; Ctrl+C para parar)
No CORE: sudo scripts/core.sh trafego <ID_origem> <ID_destino> <Mbit/s> [segundos]
"""

import socket
import sys
import time

PORT = 9999                  # porta sem ninguém à escuta: os pacotes são descartados no destino
PACKET_SIZE = 1200           # bytes de dados UDP por datagrama (abaixo da MTU, sem fragmentação)
BITS_PER_BYTE = 8
BITS_PER_MBIT = 1_000_000
DEFAULT_DURATION = 60.0      # s


def main():
    if len(sys.argv) not in (3, 4):
        sys.exit(__doc__)
    ip, mbps = sys.argv[1], float(sys.argv[2])
    duration = float(sys.argv[3]) if len(sys.argv) == 4 else DEFAULT_DURATION
    interval = PACKET_SIZE * BITS_PER_BYTE / (mbps * BITS_PER_MBIT)   # s entre datagramas
    payload = b"x" * PACKET_SIZE
    sent = 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        start = time.monotonic()
        print(f"tráfego para {ip}:{PORT} a {mbps} Mbit/s durante {duration:.0f} s")
        try:
            while True:
                now = time.monotonic()
                if now - start >= duration:
                    break
                # Ritmo pelo relógio, e não por sleeps somados: um atraso não acumula
                due = start + sent * interval
                if due > now:
                    time.sleep(due - now)
                try:
                    sock.sendto(payload, (ip, PORT))
                except OSError:
                    pass                 # ICMP de um envio anterior, ou fila cheia: segue
                sent += 1
        except KeyboardInterrupt:
            pass
        elapsed = time.monotonic() - start
    print(f"enviados {sent} datagramas em {elapsed:.1f} s "
          f"({sent * PACKET_SIZE * BITS_PER_BYTE / BITS_PER_MBIT / max(elapsed, 1e-9):.2f} Mbit/s)")


if __name__ == "__main__":
    main()
