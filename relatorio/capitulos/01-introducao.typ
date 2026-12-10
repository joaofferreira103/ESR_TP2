#import "../template.typ": todo

// Cerca de 1 página.
= Introdução <sec:introducao>

#todo[contexto: entrega de conteúdos em tempo real, CDNs e serviços _Over the Top_ @kurose2025; o
problema da solução _naïve_ (um fluxo por cliente a partir do servidor).]

#todo[objetivo do trabalho: protótipo de uma rede _overlay_ aplicacional que entrega vídeo a vários
clientes com o menor atraso e a largura de banda necessária, testado no emulador CORE.]

#todo[contribuições, em lista curta: construção do overlay com bootstrapper e autorreparação; árvores
de distribuição por fluxo; custo dos links com várias métricas; controlo em UDP fiável;
make-before-break e failover rápido; 2 servidores × 2 streams.]

#todo[organização do resto do artigo, uma frase por secção.]
