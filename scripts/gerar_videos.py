"""Gera as 4 streams de teste (filmeA a filmeD) a partir do movie.Mjpeg do livro, com o ffmpeg.

Formato do livro: cada quadro é um JPEG precedido do seu tamanho em 5 dígitos ASCII
(ex.: "06014" + 6014 bytes). O ffmpeg não lê este formato, por isso:
separar os quadros em JPEG soltos -> ffmpeg aplica o filtro a cada imagem -> juntar de novo no formato do livro.

Cada stream tem uma transformação visual diferente e o nome e o número do quadro escritos no canto,
para se ver logo na janela qual é a stream e quando se perdem quadros.

Uso (na raiz do projeto): python3 scripts/gerar_videos.py [videos/movie.Mjpeg] [videos/]
"""

import glob
import os
import shutil
import subprocess
import sys
import tempfile

LENGTH_DIGITS = 5
# Qualidade JPEG do ffmpeg (2 = melhor, 31 = pior): 8 dá quadros do tamanho dos originais (~9 KB)
JPEG_QUALITY = "8"
FONT = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"
# stream -> transformação visual (para se distinguirem à primeira vista)
VARIANTS = {
    "filmeA": "",
    "filmeB": "hflip,",
    "filmeC": "negate,",
    "filmeD": "hflip,negate,",
}


def read_frames(path):
    with open(path, "rb") as f:
        data = f.read()
    frames, pos = [], 0
    while pos < len(data):
        header = data[pos:pos + LENGTH_DIGITS]
        if not header.isdigit():
            raise ValueError(f"{path}: byte {pos}: esperado o tamanho do quadro em {LENGTH_DIGITS} dígitos")
        size = int(header)
        pos += LENGTH_DIGITS
        frames.append(data[pos:pos + size])
        pos += size
    return frames


def write_frames(path, frames):
    with open(path, "wb") as f:
        for frame in frames:
            if len(frame) >= 10 ** LENGTH_DIGITS:
                raise ValueError(f"quadro com {len(frame)} bytes não cabe em {LENGTH_DIGITS} dígitos")
            f.write(f"{len(frame):0{LENGTH_DIGITS}d}".encode("ascii") + frame)


def label_filter(name):
    # Sem a fonte DejaVu (ex.: macOS), o ffmpeg escolhe uma fonte do sistema
    font = f"fontfile={FONT}:" if os.path.exists(FONT) else ""
    return (f"drawtext={font}text='{name}  %{{n}}':x=10:y=10:fontsize=24:"
            "fontcolor=yellow:box=1:boxcolor=black@0.6:boxborderw=4")


def main(source, out_dir):
    if shutil.which("ffmpeg") is None:
        sys.exit("erro: o ffmpeg não está instalado (sudo apt install ffmpeg)")
    if not os.path.isfile(source):
        sys.exit(f"erro: {source} não existe (correr na raiz do projeto, com o vídeo em videos/)")
    frames = read_frames(source)
    print(f"{source}: {len(frames)} quadros")
    with tempfile.TemporaryDirectory() as tmp:
        for i, frame in enumerate(frames):
            with open(os.path.join(tmp, f"in{i:05d}.jpg"), "wb") as f:
                f.write(frame)
        for name, transform in VARIANTS.items():
            result = subprocess.run(
                ["ffmpeg", "-loglevel", "error", "-y", "-i", os.path.join(tmp, "in%05d.jpg"),
                 "-vf", transform + label_filter(name), "-q:v", JPEG_QUALITY,
                 os.path.join(tmp, f"{name}%05d.jpg")],
                capture_output=True, text=True)
            if result.returncode != 0:
                sys.exit(f"erro do ffmpeg em {name}:\n{result.stderr}")
            out = []
            for p in sorted(glob.glob(os.path.join(tmp, f"{name}*.jpg"))):
                with open(p, "rb") as f:
                    out.append(f.read())
            write_frames(os.path.join(out_dir, f"{name}.Mjpeg"), out)
            sizes = [len(x) for x in out]
            print(f"{name}.Mjpeg: {len(out)} quadros, média {sum(sizes) // len(sizes)} B, máx {max(sizes)} B")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "videos/movie.Mjpeg",
         sys.argv[2] if len(sys.argv) > 2 else "videos")
