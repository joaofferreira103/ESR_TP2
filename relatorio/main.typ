// Relatório do TP2 de ESR. Compilar na pasta relatorio/:
//   typst compile main.typ ESR-TP2-PLx-Gy-Rel.pdf
// Formato LNCS, máximo de 12 páginas (enunciado). Estrutura recomendada pelo enunciado:
// introdução, arquitetura, protocolos, implementação, testes e resultados, conclusões.

#import "template.typ": lncs, todo

#show: lncs.with(
  title: [Serviço _Over the Top_ para entrega de multimédia: \ uma rede _multicast_ aplicacional sobre o CORE],
  authors: (
    (name: "João Pedro Ferreira e Ferreira", number: "PG63984"),
    (name: "Pedro Manuel Macedo Rebelo", number: "PG64018"),
    (name: "Tiago Rodrigues Barros", number: "PG64035"),
  ),
  institute: [Engenharia de Serviços em Rede, Mestrado em Engenharia Informática \ Universidade do Minho, Grupo PL46],
  abstract: [
    Este artigo apresenta um protótipo de serviço _Over the Top_ para entrega de vídeo em tempo real a
    vários clientes, através de uma rede _overlay_ aplicacional testada no emulador CORE. Um
    _bootstrapper_ indica a cada nó os seus vizinhos; depois disso, a _overlay_ é mantida de forma
    distribuída, com monitorização contínua das ligações e reparação dos nós que ficam isolados. O custo
    de cada ligação combina atraso, _jitter_, perda e capacidade, medidos com _probes_. Cada servidor
    anuncia as suas _streams_ por inundação controlada, e os clientes ativam árvores de distribuição por
    fluxo com estado temporário, sem ciclos e com uma única cópia do fluxo por ligação. As mudanças de rota
    usam histerese e _make-before-break_, e a falha da Origem de um fluxo provoca uma troca imediata para
    o melhor candidato. Todo o tráfego usa UDP, com um transporte fiável próprio para o controlo. Nos
    testes com dois servidores e quatro _streams_, as mudanças de rota por degradação e os _crashes_ de nós
    intermédios não interromperam o vídeo, e o custo completo evitou uma ligação sem capacidade que uma
    métrica só de latência escolhia.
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
