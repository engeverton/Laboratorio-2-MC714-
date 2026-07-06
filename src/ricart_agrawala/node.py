"""
Exclusao mutua distribuida - algoritmo de Ricart & Agrawala (1981).

Ideia (slides Aula 6; Tanenbaum & van Steen, cap. Coordenacao; Lista 6
Q19-Q22): nao ha coordenador nem token. Para entrar na secao critica (SC),
o processo pede PERMISSAO a TODOS os outros e so entra quando todos os
N-1 responderem REPLY. Total: 2(N-1) mensagens por entrada na SC.

Regra de decisao ao receber REQUEST(ts_j, j) no processo i:

  a) i NAO quer a SC e NAO esta nela  -> responde REPLY imediatamente.
  b) i ESTA na SC                      -> ADIA a resposta (fila deferred).
  c) i TAMBEM quer a SC                -> compara prioridades:
        (ts_j, j) < (ts_i, i)  => o pedido dele e "mais antigo": REPLY ja.
        caso contrario         => ADIA.

O par (timestamp de Lamport, id) e uma ORDEM TOTAL: o id desempata
timestamps iguais de pedidos concorrentes. E exatamente o uso de relogios
logicos para ordenar eventos que o Lamport (1978) propoe - os dois
algoritmos deste trabalho se conectam aqui.

Por que isso e SEGURO (nunca dois na SC ao mesmo tempo): se i e j estao
ambos na SC, cada um respondeu REPLY ao pedido do outro enquanto o proprio
pedido estava pendente - mas a regra (c) so permite REPLY para pedido de
prioridade MAIOR; as duas comparacoes (ts_i,i)<(ts_j,j) e (ts_j,j)<(ts_i,i)
nao podem ser verdadeiras simultaneamente. Contradicao => impossivel.

Por que e JUSTO e SEM STARVATION: pedidos sao atendidos na ordem global
(ts, id); um pedido antigo nunca e ultrapassado por um novo, pois o novo
tera timestamp maior (IR1/IR2 garantem).

Fraqueza (Lista 6, Q22 - cai em prova): N pontos de falha. Se QUALQUER
processo morre e nao responde, quem pediu fica bloqueado para sempre
esperando o REPLY que nao vem. O algoritmo troca o ponto unico de falha do
centralizado por N pontos de falha. (Melhoria classica: REPLY negativo +
timeout; fora do escopo desta implementacao base.)

ARMADILHA DE IMPLEMENTACAO (documentada no relatorio): o estado
(requesting, my_req_ts, deferred, pending) e tocado pela thread principal
E pelas threads de conexao TCP. Todo acesso e protegido por um unico
threading.Condition - lock + notificacao quando chega o ultimo REPLY.
Esquecer de esvaziar `deferred` ao SAIR da SC causa DEADLOCK do sistema
inteiro (todo mundo esperando REPLY adiado que nunca sai).

Variaveis de ambiente:
  NODE_ID, PEERS  como nos demais
  NUM_CS          quantas vezes cada no entra na SC (default 2)
  CS_DURATION     segundos dentro da SC (default 1.0)
"""

import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.clock import LamportClock
from common.log_config import setup_logging
from common.messaging import MessageServer, PeerRegistry


class RicartAgrawalaNode:
    def __init__(self, node_id: int, peers: PeerRegistry, cs_duration: float) -> None:
        self.id = node_id
        self.peers = peers
        self.cs_duration = cs_duration
        self.clock = LamportClock()
        self.log = setup_logging(node_id)

        # --- estado compartilhado entre threads (protegido por self.cond) ---
        self.cond = threading.Condition()
        self.requesting = False          # True entre "quero a SC" e "sai da SC"
        self.in_cs = False               # True somente dentro da SC
        self.my_req_ts: int | None = None  # timestamp do MEU pedido corrente
        self.pending_replies: set[int] = set()  # de quem ainda espero REPLY
        self.deferred: list[int] = []    # ids cujas respostas eu adiei

    # ------------------------------------------------------------------ #
    # Lado "servidor": reacao a mensagens (roda nas threads de conexao)  #
    # ------------------------------------------------------------------ #
    def on_message(self, msg: dict) -> None:
        mtype = msg["type"]
        sender = msg["sender"]
        self.clock.update(msg["ts"])  # IR2 sempre, para qualquer mensagem

        if mtype == "REQUEST":
            self._handle_request(sender, msg["req_ts"])
        elif mtype == "REPLY":
            self._handle_reply(sender)

    def _handle_request(self, sender: int, req_ts: int) -> None:
        with self.cond:
            # Prioridade = ordem lexicografica do par (timestamp, id).
            # Tuplas do Python comparam exatamente assim - (3,1) < (3,2).
            i_have_priority = (
                self.requesting
                and (self.my_req_ts, self.id) < (req_ts, sender)
            )
            if self.in_cs or i_have_priority:
                # Casos (b) e (c-adiar): guardo o id; respondo ao sair da SC.
                self.deferred.append(sender)
                self.log.info(
                    "L=%02d | REQUEST(ts=%d) de node-%d ADIADO "
                    "(meu pedido: ts=%s, in_cs=%s)",
                    self.clock.value, req_ts, sender, self.my_req_ts, self.in_cs,
                )
                return
        # Casos (a) e (c-ceder): REPLY imediato - FORA do lock, para nao
        # segurar o estado durante I/O de rede (evita contencao e deadlock
        # se a rede travar).
        self._send_reply(sender)

    def _send_reply(self, target: int) -> None:
        ts = self.clock.tick()  # IR1: envio e evento
        self.log.info("L=%02d | REPLY para node-%d", ts, target)
        self.peers.send_to(target, {"type": "REPLY", "sender": self.id, "ts": ts})

    def _handle_reply(self, sender: int) -> None:
        with self.cond:
            self.pending_replies.discard(sender)
            self.log.info(
                "L=%02d | REPLY de node-%d recebido (faltam: %s)",
                self.clock.value, sender, sorted(self.pending_replies) or "nenhum",
            )
            if not self.pending_replies:
                # Ultimo REPLY chegou: acorda a thread principal que esta
                # bloqueada em wait() dentro de request_cs().
                self.cond.notify_all()

    # ------------------------------------------------------------------ #
    # Lado "cliente": protocolo de entrada/saida da SC (thread principal) #
    # ------------------------------------------------------------------ #
    def request_cs(self) -> None:
        with self.cond:
            self.requesting = True
            # tick() DENTRO do lock do estado: o par (my_req_ts, requesting)
            # precisa ficar visivel atomicamente para as threads que
            # processam REQUESTs concorrentes - senao uma corrida sutil
            # poderia responder REPLY com base em estado incompleto.
            self.my_req_ts = self.clock.tick()
            self.pending_replies = set(self.peers.others.keys())
            req = {
                "type": "REQUEST",
                "sender": self.id,
                "ts": self.my_req_ts,
                "req_ts": self.my_req_ts,
            }
            self.log.info(
                "L=%02d | QUERO a SC - REQUEST(ts=%d) para %s",
                self.my_req_ts, self.my_req_ts, sorted(self.pending_replies),
            )
        # Broadcast fora do lock (I/O de rede nao deve segurar estado).
        self.peers.broadcast(req)

        with self.cond:
            # wait() libera o lock enquanto dorme e o readquire ao acordar -
            # e isso que permite que _handle_reply rode nesse meio-tempo.
            # O loop protege contra "spurious wakeups" (doc oficial do
            # threading recomenda sempre wait dentro de while).
            while self.pending_replies:
                self.cond.wait()
            self.in_cs = True

    def release_cs(self) -> None:
        with self.cond:
            self.in_cs = False
            self.requesting = False
            self.my_req_ts = None
            to_release, self.deferred = self.deferred, []
        # PASSO CRITICO do algoritmo: responder todos os pedidos adiados.
        # Se esta linha faltar, os nos adiados esperam para sempre => deadlock.
        for pid in to_release:
            self._send_reply(pid)

    def critical_section(self, round_n: int) -> None:
        """A "SC" de demonstracao: logs delimitadores + sleep."""
        self.log.info(">>> ENTREI na secao critica (rodada %d) <<<", round_n)
        time.sleep(self.cs_duration)
        self.log.info("<<< SAINDO da secao critica (rodada %d) >>>", round_n)


def main() -> None:
    node_id = int(os.environ["NODE_ID"])
    peers = PeerRegistry(os.environ["PEERS"], node_id)
    num_cs = int(os.environ.get("NUM_CS", "2"))
    cs_duration = float(os.environ.get("CS_DURATION", "1.0"))

    node = RicartAgrawalaNode(node_id, peers, cs_duration)

    _, my_port = peers.address_of(node_id)
    server = MessageServer("0.0.0.0", my_port, node.on_message)
    server.start_in_background()
    node.log.info("servidor TCP escutando na porta %d", my_port)

    # Espera fixa para todos os servidores subirem (o retry do transporte
    # ja protege, mas isso deixa os logs iniciais mais limpos).
    time.sleep(2.0)

    # Todos pedem a SC "ao mesmo tempo" => forca a disputa que queremos
    # demonstrar: os REQUESTs concorrentes sao ordenados por (ts, id).
    for round_n in range(1, num_cs + 1):
        node.request_cs()
        node.critical_section(round_n)
        node.release_cs()
        time.sleep(0.3)  # respiro entre rodadas, facilita ler o log

    time.sleep(5.0)  # janela para responder REQUESTs finais dos outros
    node.log.info("FIM | relogio final L=%02d", node.clock.value)


if __name__ == "__main__":
    main()
