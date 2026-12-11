#import "../template.typ": todo

// Cerca de 0,7 páginas.
= Introdução <sec:introducao>

A Internet passou de uma rede de comunicação entre sistemas finais para uma rede de consumo de conteúdos,
muitas vezes em tempo real. A entrega em massa desses conteúdos é hoje resolvida por redes de entrega de
conteúdos (CDN) e por serviços construídos sobre a camada de aplicação, ditos _Over the Top_ (OTT)
@kurose2025, que podem formar a sua própria rede _overlay_ sobre os protocolos de transporte da Internet.
Sem _overlay_, cada cliente abre uma ligação ao servidor, que gera um fluxo idêntico por cliente; a partir
de um certo número de clientes, o servidor ou as ligações junto dele deixam de os suportar. Com uma
_overlay_, nós intermédios recebem o fluxo uma única vez e replicam-no para os ramos que o pedem, como num
_multicast_ feito na camada de aplicação.

Este artigo descreve o desenho, a implementação e os testes no emulador CORE @ahrenholz2008 de um
protótipo desse serviço, que entrega vídeo a vários clientes com o menor atraso e a largura de banda
necessária e se mantém quando nós entram, saem ou falham e quando as ligações mudam. As contribuições
principais são: uma _overlay_ criada a partir de um _bootstrapper_ e mantida de forma distribuída, com
autorreparação; um custo por ligação que combina atraso, _jitter_, perda e capacidade; árvores de
distribuição por fluxo, anunciadas pelos servidores e ativadas pelos clientes com estado temporário
(_soft state_); mudanças de rota sem cortes no vídeo; e um protocolo de controlo sobre UDP com
fiabilidade própria.

A @sec:arquitetura apresenta a arquitetura, a @sec:protocolos os protocolos, a @sec:implementacao a
implementação, a @sec:testes os testes e uma apreciação crítica, e a @sec:conclusoes as conclusões.
