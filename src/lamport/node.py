"""
Demonstracao do relogio logico de Lamport com troca de mensagens TCP real.

Cenario: N nos; cada no executa alguns eventos internos e envia mensagens
de aplicacao (MSG) para o "proximo" no do anel (id+1, com wrap-around).
Cada linha de log mostra o relogio logico ANTES/DEPOIS de cada regra, para
enxergar IR1 e IR2 acontecendo:

  - EVENTO_INTERNO  -> IR1 (C = C+1)
  - ENVIO           -> IR1 e a mensagem carrega o timestamp
  - RECEBIMENTO     -> IR2 (C = max(C, T) + 1)

O que observar na saida (e mostrar no video):
  1. O timestamp de RECEBIMENTO e sempre MAIOR que o de envio da mesma
     mensagem => Clock Condition satisfeita (a -> b implica C(a) < C(b)).
  2. Nos "lentos" saltam o relogio ao receber de nos "rapidos" (efeito do
     max() da IR2).
  3. Eventos em nos diferentes podem ter o MESMO timestamp => sao
     concorrentes; Lamport nao os ordena (Lista 6, Q15). O desempate
     classico (usado no Ricart-Agrawala) e o par (timestamp, id).

Variaveis de ambiente:
  NODE_ID       id inteiro deste no (1..N)
  PEERS         "1:host:porta,2:host:porta,..."
  NUM_EVENTS    quantos ciclos evento-interno + envio executar (default 3)
"""

import os
import random
import sys
import time

# Permite `python -m lamport.node` a partir de src/ e execucao via Docker.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.clock import LamportClock
from common.log_config import setup_logging
from common.messaging import MessageServer, PeerRegistry


def main() -> None:
    node_id = int(os.environ["NODE_ID"])
    peers = PeerRegistry(os.environ["PEERS"], node_id)
    num_events = int(os.environ.get("NUM_EVENTS", "3"))
    log = setup_logging(node_id)

    clock = LamportClock()

    def on_message(msg: dict) -> None:
        """
        Callback executado na thread da conexao TCP (uma por mensagem).
        Aplica IR2 e loga o "salto" do relogio.
        """
        before = clock.value
        new_ts = clock.update(msg["ts"])  # IR2: max(local, remoto) + 1
        log.info(
            "L=%02d | RECEBI msg #%s de node-%s (ts_remoto=%d, local_antes=%d)",
            new_ts, msg["seq"], msg["sender"], msg["ts"], before,
        )

    # Sobe o servidor ANTES de qualquer envio: os peers ja podem nos achar.
    my_host, my_port = peers.address_of(node_id)
    server = MessageServer("0.0.0.0", my_port, on_message)
    server.start_in_background()
    log.info("L=%02d | servidor TCP escutando em %s:%d", clock.value, my_host, my_port)

    # Pequena espera inicial escalonada pelo id: gera interleavings mais
    # interessantes (nos comecam defasados) sem precisar de aleatoriedade.
    time.sleep(0.5 + 0.3 * node_id)

    # Destino fixo: proximo no do "anel" logico. Deterministico => a saida
    # e reprodutivel o suficiente para explicar no video.
    ids = sorted(peers.peers)
    target = ids[(ids.index(node_id) + 1) % len(ids)]

    for seq in range(1, num_events + 1):
        # --- evento interno (simula computacao local) ------------------
        ts = clock.tick()  # IR1
        log.info("L=%02d | EVENTO interno #%d", ts, seq)
        time.sleep(random.uniform(0.1, 0.4))

        # --- envio ------------------------------------------------------
        ts = clock.tick()  # IR1: o envio tambem e um evento
        msg = {"type": "MSG", "sender": node_id, "seq": seq, "ts": ts}
        log.info("L=%02d | ENVIO msg #%d para node-%d", ts, seq, target)
        peers.send_to(target, msg)
        time.sleep(random.uniform(0.1, 0.4))

    # Janela para receber mensagens atrasadas dos outros nos antes de sair.
    time.sleep(3.0)
    log.info("L=%02d | FIM (valor final do relogio)", clock.value)


if __name__ == "__main__":
    main()
