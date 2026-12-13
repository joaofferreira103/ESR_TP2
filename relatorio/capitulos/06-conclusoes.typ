#import "../template.typ": todo

// Cerca de 0,5 páginas.
= Conclusões e trabalho futuro <sec:conclusoes>

Concebemos e testámos no CORE um serviço OTT que entrega vídeo a vários clientes por uma _overlay_
aplicacional mantida de forma distribuída, com árvores por fluxo anunciadas pelos servidores e ativadas
pelos clientes. Os testes mostraram que cada fluxo atravessa cada
ligação no máximo uma vez, que as mudanças de rota com _make-before-break_ e os _crashes_ não interrompem
o vídeo, e que o custo completo evita uma ligação sem capacidade que o custo só de latência escolhia. Os testes no
emulador revelaram dez problemas, quase todos ligados à temporização real da rede.

Como trabalho futuro, propomos: admissão de fluxos; preferir um ramo já ativo quando o custo for
próximo (os anúncios já levam o estado de cada _stream_); ajustar o ritmo de reprodução ao nível do
_buffer_; quadros divididos abaixo da MTU; e uma histerese adaptada ao ruído de cada ligação.
