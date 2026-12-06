"""Thread de temporizadores: executa tarefas periódicas (novas ligações, dump do estado e, nas fases
seguintes, anúncios, probes, renovações e expirações).

Todas as tarefas correm na mesma thread, uma de cada vez: têm de ser rápidas e não podem bloquear
(enviar pelo canal de controlo, através das filas dos vizinhos, nunca diretamente no socket).
"""

import threading
import time

IDLE_WAIT = 1.0     # s: espera máxima sem tarefas registadas (add_periodic acorda a thread)


def run_at_fixed_rate(stop_event, interval, action):
    """Chama action() a cada interval segundos até stop_event, numa thread dedicada (servidor e cliente de vídeo).

    Ritmo fixo (próximo instante += intervalo) para não acumular desvio. Se uma volta se atrasar mais
    do que um intervalo, não recupera em rajada: recomeça a contar a partir desse instante.
    """
    next_tick = time.monotonic()
    while not stop_event.is_set():
        action()
        next_tick += interval
        delay = next_tick - time.monotonic()
        if delay < 0:
            next_tick = time.monotonic()
            delay = 0
        stop_event.wait(delay)


class _Task:
    def __init__(self, name, interval, func, next_run):
        self.name = name
        self.interval = interval
        self.func = func
        self.next_run = next_run


class Scheduler:
    def __init__(self, logger):
        self.logger = logger
        self._tasks = []
        # Lock próprio (não o global): protege só a lista de tarefas e serve para acordar a thread
        self._cond = threading.Condition()
        self._running = False
        self._thread = None

    def add_periodic(self, name, interval, func):
        """Regista func() para correr a cada interval segundos. A primeira execução é ao fim de um intervalo."""
        with self._cond:
            self._tasks.append(_Task(name, interval, func, time.monotonic() + interval))
            self._cond.notify()  # a nova tarefa pode ser a próxima a correr

    def call_later(self, name, delay, func):
        """Regista func() para correr uma única vez, daqui a delay segundos (ex.: reavaliar uma rota)."""
        with self._cond:
            self._tasks.append(_Task(name, None, func, time.monotonic() + delay))
            self._cond.notify()

    def start(self):
        self._running = True
        self._thread = threading.Thread(target=self._loop, name="scheduler", daemon=True)
        self._thread.start()

    def stop(self):
        with self._cond:
            self._running = False
            self._cond.notify()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join()

    def _loop(self):
        while True:
            with self._cond:
                if not self._running:
                    return
                now = time.monotonic()
                due = [t for t in self._tasks if t.next_run <= now]
                if not due:
                    # Dorme até à próxima tarefa (ou até ser acordado por add_periodic/stop)
                    timeout = min((t.next_run for t in self._tasks), default=now + IDLE_WAIT) - now
                    self._cond.wait(timeout)
                    continue
            # As tarefas correm fora do lock do scheduler
            for task in due:
                self._run(task)

    def _run(self, task):
        try:
            task.func()
        except Exception:
            self.logger.exception(f"erro na tarefa periódica '{task.name}'")
        if task.interval is None:   # tarefa de uma só vez (call_later): sai da lista
            with self._cond:
                self._tasks.remove(task)
            return
        # Ritmo fixo (next_run += interval) para não acumular desvio; se a tarefa se atrasou
        # mais do que um intervalo, salta as execuções perdidas em vez de as fazer todas seguidas
        with self._cond:
            task.next_run += task.interval
            now = time.monotonic()
            if task.next_run < now:
                task.next_run = now + task.interval
