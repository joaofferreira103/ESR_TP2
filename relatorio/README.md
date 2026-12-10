# Relatório (Typst)

Relatório do TP2 em formato de artigo LNCS, com um máximo de 12 páginas (regras no enunciado, `docs/enunciado TP2.pdf`).

```
relatorio/
├── main.typ            # título, autores, resumo e a ordem dos capítulos
├── template.typ        # formato LNCS (página, letra, secções, legendas) e a caixa #todo
├── referencias.bib     # bibliografia (só aparecem as referências citadas com @chave)
├── capitulos/          # um ficheiro por secção: 01-introducao.typ ... 06-conclusoes.typ
└── imagens/            # figuras (diagramas, capturas do visualizador, gráficos)
```

## Compilar

Instalar o Typst (`brew install typst`, ou a extensão Tinymist no VS Code, que mostra o PDF ao vivo). Na pasta `relatorio/`:

```bash
typst watch main.typ          # recompila a cada alteração
typst compile main.typ ESR-TP2-PLx-Gy-Rel.pdf   # versão para entregar (substituir x e y)
```

O PDF não vai para o git (`.gitignore`).

## Convenções

- Cada capítulo começa com `#import "../template.typ": todo` e tem a sua etiqueta (ex.: `<sec:arvores>`), para referências cruzadas com `@sec:arvores`.
- Figuras em `imagens/`, com nomes descritivos em minúsculas (ex.: `arvore-o6-replicacao.png`), inseridas com `#figure(image("../imagens/<nome>"), caption: [...]) <fig:nome>`.
- Tabelas com `#figure(table(...), caption: [...]) <tab:nome>`; a legenda fica por cima, como no LNCS.
- Citações com `@chave` (ex.: `@rfc6298`); a lista de referências é gerada no fim.
- O que falta escrever fica numa caixa `#todo[...]`. Antes de entregar: `grep -rn "#todo" relatorio/` tem de dar vazio.
- Cada capítulo tem no início um comentário com as páginas previstas, para caber nas 12.
