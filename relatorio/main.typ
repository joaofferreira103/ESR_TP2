// Relatório do TP2 de ESR. Compilar na pasta relatorio/:
//   typst compile main.typ ESR-TP2-PLx-Gy-Rel.pdf
// Formato LNCS, máximo de 12 páginas (enunciado). Estrutura recomendada pelo enunciado:
// introdução, arquitetura, protocolos, implementação, testes e resultados, conclusões.

#import "template.typ": lncs, todo

#show: lncs.with(
  title: [Serviço _Over the Top_ para entrega de multimédia: \ uma rede _multicast_ aplicacional sobre o CORE],
  // TODO: nomes e números de todos os elementos do grupo
  authors: (
    (name: "Nome Apelido", number: "a00000"),
    (name: "Nome Apelido", number: "a00000"),
    (name: "Nome Apelido", number: "a00000"),
  ),
  institute: [Engenharia de Serviços em Rede, Mestrado em Engenharia Informática \ Universidade do Minho, Grupo PLx-Gy],
  email: "{a00000,a00000,a00000}@alunos.uminho.pt",
  abstract: [
    #todo[resumo de 150 a 250 palavras: o problema, a solução (overlay com bootstrapper, árvores por
    fluxo com ativação por _soft state_, métricas completas por link, controlo em UDP fiável) e os
    principais resultados dos testes no CORE.]
  ],
  keywords: ("Overlay", "Multicast aplicacional", "Streaming", "OTT", "CORE"),
)

#include "capitulos/01-introducao.typ"
#include "capitulos/02-arquitetura.typ"
#include "capitulos/03-protocolos.typ"
#include "capitulos/04-implementacao.typ"
#include "capitulos/05-testes.typ"
#include "capitulos/06-conclusoes.typ"

#bibliography("referencias.bib")
