#import "../template.typ": todo

// Cerca de 0,5 páginas.
= Conclusões e trabalho futuro <sec:conclusoes>

Concebemos e testámos no CORE um serviço OTT que entrega vídeo a vários clientes através de uma rede
_overlay_ aplicacional. A _overlay_ forma-se a partir de um _bootstrapper_ e é depois mantida de forma
distribuída, com deteção de falhas e reparação de nós isolados. As rotas são árvores de distribuição por
fluxo, construídas por anúncios dos servidores com um custo que combina atraso, _jitter_, perda e
capacidade, e ativadas pelos clientes com _soft state_. Os testes mostraram que cada fluxo atravessa cada
ligação no máximo uma vez, que as mudanças de rota com _make-before-break_ e os _crashes_ não interrompem
o vídeo, e que o custo completo evita uma ligação sem capacidade que o custo só de latência escolhia. Os
testes no emulador foram essenciais: revelaram nove problemas que os testes unitários não mostravam, quase
todos ligados à temporização real da rede.

Como trabalho futuro, propomos: usar o débito recebido nas ligações ativas para detetar saturação e
não ativar um fluxo num caminho sem capacidade (admissão de fluxos); preferir um ramo já ativo quando o
custo for próximo, para partilhar mais ligações (os anúncios já levam o estado de cada _stream_);
reproduzir um pouco mais devagar ou mais depressa conforme o nível do _buffer_, para compensar a diferença
entre os relógios do servidor e do cliente; e dividir os quadros em pacotes abaixo da MTU, para uma perda
não custar o quadro inteiro.
