"""Janela do cliente de vídeo (--client sem --no-gui): lista de streams, botões Ver / Parar, imagem e métricas QoE.

Módulo à parte de ott.client para o modo sem janela não importar o Tkinter nem o Pillow (os nós do CORE
lançados pelo core.sh não têm ecrã).

O Tkinter só pode ser usado pela thread que criou a janela, por isso a janela corre na thread principal
(Node.run) e nenhuma outra thread lhe toca: o "relógio" do leitor é um after() a cada DATA_INTERVAL que
chama ClientService.poll() (o mesmo que a thread do modo sem janela) e mostra o quadro devolvido. O pedido
de paragem (comando "sair", Ctrl+C) chega por um threading.Event que o after() verifica.

Imagem: o Pillow descodifica o JPEG e converte-o para PPM, um formato que o Tkinter lê sozinho. O código
do livro usa o ImageTk, mas no Ubuntu/Debian esse módulo vem num pacote à parte (python3-pil.imagetk);
a conversão custa cerca de 1,5 ms por quadro, muito abaixo dos 50 ms entre quadros.
"""

import io
import time
import tkinter

from PIL import Image

from ott import config
from ott.client import WindowError, available_flows

EMPTY_TEXT = "escolhe uma stream da lista e carrega em Ver"


def jpeg_to_photo(frame):
    """Converte um quadro JPEG numa imagem do Tkinter (via PPM). Lança OSError/ValueError se o JPEG for inválido."""
    image = Image.open(io.BytesIO(frame)).convert("RGB")
    buffer = io.BytesIO()
    image.save(buffer, format="PPM")
    return tkinter.PhotoImage(data=buffer.getvalue(), format="PPM")


class VideoWindow:
    def __init__(self, node_id, state, client, stop_event, logger, interval=config.DATA_INTERVAL):
        """Cria a janela (na thread principal). Lança WindowError se não houver ecrã."""
        self.state = state
        self.client = client
        self.stop_event = stop_event
        self.logger = logger
        self.interval = interval
        try:
            self.root = tkinter.Tk()
        except tkinter.TclError as e:
            raise WindowError(f"não foi possível abrir a janela ({e})") from e
        self.root.title(f"{node_id} - cliente OTT")
        self.root.protocol("WM_DELETE_WINDOW", self.stop_event.set)     # fechar a janela = "sair"
        self._photo = None          # referência à imagem atual (sem ela o Tkinter apaga-a)
        self._blank = tkinter.PhotoImage(width=1, height=1)    # imagem vazia: deixa o Label medir-se em píxeis
        self._flows = []
        self._next_tick = None
        self._build()

    def _build(self):
        left = tkinter.Frame(self.root)
        left.pack(side=tkinter.LEFT, fill=tkinter.Y, padx=6, pady=6)
        tkinter.Label(left, text="Streams disponíveis").pack(anchor=tkinter.W)
        self.listbox = tkinter.Listbox(left, width=18, height=10, exportselection=False)
        self.listbox.pack(fill=tkinter.Y, expand=True)
        self.listbox.bind("<Double-Button-1>", lambda _event: self._watch())
        buttons = tkinter.Frame(left)
        buttons.pack(fill=tkinter.X, pady=(4, 0))
        tkinter.Button(buttons, text="Ver", command=self._watch).pack(side=tkinter.LEFT, expand=True, fill=tkinter.X)
        tkinter.Button(buttons, text="Parar", command=self._stop_watching).pack(
            side=tkinter.LEFT, expand=True, fill=tkinter.X)

        right = tkinter.Frame(self.root)
        right.pack(side=tkinter.LEFT, fill=tkinter.BOTH, expand=True, padx=6, pady=6)
        # Tamanho fixo (o do vídeo do livro): a janela não muda de tamanho entre o texto e a imagem
        self.video = tkinter.Label(right, text=EMPTY_TEXT, width=384, height=288, bg="black", fg="white",
                                   image=self._blank, compound=tkinter.CENTER)
        self.video.pack()
        self.status = tkinter.Label(right, text="", justify=tkinter.LEFT, anchor=tkinter.W, wraplength=384)
        self.status.pack(fill=tkinter.X, pady=(6, 0))

    # --- Botões ---

    def _watch(self):
        selection = self.listbox.curselection()
        if not selection:
            self.status.configure(text="escolhe primeiro uma stream da lista")
            return
        self._show_empty("a encher o buffer...")
        self.status.configure(text=self.client.watch(self._flows[selection[0]]))

    def _stop_watching(self):
        self._show_empty(EMPTY_TEXT)
        self.status.configure(text=self.client.stop_watching())

    def _show_empty(self, text):
        self._photo = None
        self.video.configure(image=self._blank, text=text)

    # --- Ciclos (after) ---

    def run(self):
        """Corre a janela até ser fechada ou até ao pedido de paragem. Chamar na thread principal."""
        self._next_tick = time.monotonic()
        self._tick()
        self._refresh()
        self.root.mainloop()
        self.root.destroy()

    def _tick(self):
        """Um tique do leitor: mostra o quadro devolvido (None = fica o anterior)."""
        if self.stop_event.is_set():
            self.root.quit()
            return
        frame = self.client.poll()
        if frame is not None:
            try:
                self._photo = jpeg_to_photo(frame)
                self.video.configure(image=self._photo, text="")
            except (OSError, ValueError, tkinter.TclError) as e:
                self.logger.debug(f"cliente: quadro JPEG inválido ignorado ({e})")
        # Ritmo fixo, como run_at_fixed_rate: o after() sozinho iria acumulando atraso
        self._next_tick += self.interval
        delay = self._next_tick - time.monotonic()
        if delay < 0:
            self._next_tick = time.monotonic()
            delay = 0
        self.root.after(int(delay * 1000), self._tick)

    def _refresh(self):
        """Atualiza a lista de streams (pelos ANNOUNCE) e a linha de métricas QoE."""
        flows = available_flows(self.state)
        if flows != self._flows:
            selected = self.listbox.curselection()
            selected_flow = self._flows[selected[0]] if selected else None
            self._flows = flows
            self.listbox.delete(0, tkinter.END)
            for flow in flows:
                self.listbox.insert(tkinter.END, flow)
            if selected_flow in flows:
                self.listbox.selection_set(flows.index(selected_flow))
        if self.client.player.flow is not None:
            self.status.configure(text=self.client.qoe_text())
        self.root.after(int(config.CLIENT_REFRESH_INTERVAL * 1000), self._refresh)
