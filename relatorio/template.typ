// Formato do relatório: aproximação ao LNCS (Lecture Notes in Computer Science), como pede o enunciado.
// Mancha de texto de 12,2 × 19,3 cm numa folha A4, letra de 10 pt (New Computer Modern, a do LaTeX),
// título a 14 pt, secções numeradas como no llncs.cls e legendas a 9 pt.

// Caixa para o que ainda falta escrever. Procurar "#todo" antes de entregar: não pode sobrar nenhuma.
#let todo(body) = block(
  width: 100%,
  inset: 6pt,
  radius: 2pt,
  fill: rgb("#fff4d6"),
  stroke: 0.5pt + rgb("#d4a017"),
  text(size: 8.5pt, fill: rgb("#7a5a00"))[*Por fazer:* #body],
)

#let lncs(
  title: none,
  authors: (),        // ((name: "...", number: "a12345"), ...)
  institute: none,
  email: none,
  abstract: none,
  keywords: (),
  body,
) = {
  set document(title: title, author: authors.map(a => a.name))
  set page(
    paper: "a4",
    margin: (x: 4.4cm, y: 5.2cm),
    numbering: "1",
    number-align: center,
  )
  set text(font: "New Computer Modern", size: 10pt, lang: "pt", region: "pt")
  set par(justify: true, leading: 0.55em, spacing: 0.55em, first-line-indent: 15pt)

  // Secções como no LNCS: "1 Introdução" (12 pt), "1.1 ..." (10 pt), nível 3 em itálico
  set heading(numbering: "1.1")
  show heading: set block(above: 1.4em, below: 0.9em)
  show heading.where(level: 1): set text(size: 12pt, weight: "bold")
  show heading.where(level: 2): set text(size: 10pt, weight: "bold")
  show heading.where(level: 3): it => text(size: 10pt, style: "italic", weight: "regular", it.body)

  // Figuras e tabelas: legenda a 9 pt; nas tabelas a legenda fica por cima
  // Figuras e tabelas flutuam para o topo ou o fundo da página, como no LaTeX, sem deixar buracos
  set figure(gap: 0.8em, placement: auto)
  show figure.caption: set text(size: 9pt)
  show figure.where(kind: table): set figure.caption(position: top)
  show figure.where(kind: image): set figure(supplement: [Fig.])
  show figure.where(kind: table): set figure(supplement: [Tabela])
  set table(stroke: none, inset: (x: 5pt, y: 3pt))
  show table: set text(size: 8.5pt)
  show table: set par(justify: false)

  // Código e listagens
  show raw: set text(font: "DejaVu Sans Mono", size: 8pt)
  show raw.where(block: true): block.with(width: 100%, inset: 5pt, fill: luma(245), radius: 2pt)

  set bibliography(title: "Referências", style: "springer-lecture-notes-in-computer-science")

  // Cabeçalho do artigo
  align(center)[
    #text(size: 14pt, weight: "bold", title)
    #v(1.2em)
    #block(par(justify: false, authors.map(a => [#a.name (#a.number)]).join(", ", last: " e ")))
    #v(0.8em)
    #text(size: 9pt)[#institute #if email != none [\ #raw(email)]]
  ]
  v(1.5em)
  if abstract != none {
    pad(x: 1cm)[
      #set text(size: 9pt)
      #set par(first-line-indent: 0pt)
      *Resumo.* #abstract
      #v(0.5em)
      *Palavras-chave:* #keywords.join(" · ")
    ]
  }
  v(1em)

  body
}
