"""
Relogio logico de Lamport (Lamport, 1978).

A ideia central: em um sistema distribuido nao existe relogio fisico global
confiavel. O que conseguimos garantir e uma ORDEM PARCIAL de eventos baseada
na relacao "aconteceu-antes" (happened-before, "->"):

  1. Se a e b sao eventos no MESMO processo e a vem antes de b, entao a -> b.
  2. Se a e o ENVIO de uma mensagem e b e o RECEBIMENTO dela, entao a -> b.
  3. Transitividade: a -> b e b -> c implica a -> c.

O relogio de Lamport atribui um inteiro C(e) a cada evento respeitando a
"Clock Condition": se a -> b, entao C(a) < C(b). Para isso bastam duas regras
(IR1 e IR2 no paper original; slides da Aula 6 do curso):

  IR1: antes de cada evento local (inclusive envio), o processo incrementa
       seu contador: C = C + 1.
  IR2: toda mensagem carrega o timestamp T do envio. Ao receber, o processo
       ajusta: C = max(C, T) + 1.

ATENCAO (cai em prova - Lista 6, Q15): a implicacao e so em UMA direcao.
C(a) < C(b) NAO garante a -> b; os eventos podem ser concorrentes. Quem
captura causalidade completa sao os relogios vetoriais.

Por que a classe usa um Lock: o no tem varias threads (uma por conexao TCP
recebida + a thread principal da aplicacao). Sem lock, dois "C = C + 1"
simultaneos podem se sobrescrever (read-modify-write nao e atomico), e o
relogio violaria IR1. O lock torna tick() e update() atomicos.
"""

import threading


class LamportClock:
    """Contador logico compartilhado entre as threads de um mesmo processo."""

    def __init__(self) -> None:
        self._value = 0
        # RLock nao e necessario (nao ha reentrancia); Lock simples basta.
        self._lock = threading.Lock()

    def tick(self) -> int:
        """
        Regra IR1: evento local ou envio de mensagem.

        Retorna o NOVO valor, que deve ser usado como timestamp do evento.
        Incremento e leitura ficam na mesma secao critica de proposito:
        se separassemos (tick(); depois ler .value), outra thread poderia
        incrementar no meio e o timestamp registrado ficaria errado.
        """
        with self._lock:
            self._value += 1
            return self._value

    def update(self, received_ts: int) -> int:
        """
        Regra IR2: recebimento de mensagem com timestamp `received_ts`.

        max() garante que o relogio local "salta" para frente se o remetente
        estava adiantado; o +1 garante que o evento de recebimento fica
        estritamente DEPOIS do envio (C(recv) > C(send)), preservando a
        Clock Condition para a regra 2 do happened-before.
        """
        with self._lock:
            self._value = max(self._value, received_ts) + 1
            return self._value

    @property
    def value(self) -> int:
        """Leitura pontual (para logs). Protegida por lock por consistencia."""
        with self._lock:
            return self._value
