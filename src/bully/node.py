"""
Eleicao de lider - algoritmo Bully / "do valentao" (Garcia-Molina, 1982).

Premissas do modelo (slides Aula 6; Tanenbaum & van Steen, cap. Coordenacao):
  - Cada processo tem um ID unico e TODOS conhecem os IDs de todos.
  - Falha e do tipo crash (fail-stop): o processo para; nao ha comportamento
    bizantino.
  - O vencedor da eleicao e SEMPRE o processo VIVO de maior ID - dai o nome
    "valentao": o maior "passa por cima" dos menores.

Mensagens:
  ELECTION    P detectou coordenador morto -> envia so aos IDs MAIORES.
  OK          "estou vivo, deixa comigo" -> resposta de um ID maior; quem
              recebe OK desiste de vencer e aguarda o anuncio.
  COORDINATOR o vencedor anuncia a todos que e o novo coordenador.

Fluxo de uma eleicao iniciada por P:
  1. P envia ELECTION a todos com ID > P.
  2. Ninguem responde em T segundos? => P venceu: broadcast COORDINATOR.
  3. Alguem respondeu OK? => P espera o anuncio; se o anuncio nao chega
     (o "maior" morreu no meio da eleicao), P reinicia a eleicao.
  4. Quem recebe ELECTION responde OK e inicia a propria eleicao (se ja
     nao estiver em uma) - assim a disputa "sobe" ate o maior ID vivo.

Pergunta classica (Lista 6, Q24 - cai em prova): e se DOIS processos
detectam a queda ao mesmo tempo e convocam eleicoes simultaneas? Nao ha
problema de corretude: ambos os fluxos convergem para o mesmo vencedor (o
maior ID vivo), que anuncia COORDINATOR; anuncios duplicados sao idempotentes
(atribuicao da mesma variavel). Custa apenas mensagens extras - pior caso
O(N^2) quando o menor ID inicia.

Deteccao de falha nesta implementacao: o coordenador difunde HEARTBEAT
("ALIVE") a cada HEARTBEAT_INTERVAL; cada seguidor tem uma thread monitora
que verifica se o ultimo heartbeat esta mais velho que FAILURE_TIMEOUT.
(Alternativa equivalente: seguidores mandam PING e esperam PONG; escolhemos
o push do coordenador por ter menos estado de pareamento pergunta/resposta.
A deteccao por timeout e, na pratica, a UNICA possivel em sistema assincrono
- e e imperfeita por natureza: um falso positivo por rede lenta dispara
eleicao desnecessaria, mas o algoritmo continua correto, apenas gasta
mensagens.)

Simulacao de falha para a demo:
  - Docker:  `docker compose -f docker-compose.bully.yml kill node5`
  - Local/CI: env DIE_AFTER=segundos faz o no encerrar sozinho (os testes
    automatizados usam isso para derrubar o coordenador inicial).

Variaveis de ambiente:
  NODE_ID, PEERS      como nos demais
  DIE_AFTER           (opcional) segundos ate este no "morrer" (simula crash)
  RUN_FOR             segundos totais de execucao (default 30)
"""

import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.clock import LamportClock
from common.log_config import setup_logging
from common.messaging import MessageServer, PeerRegistry

HEARTBEAT_INTERVAL = 1.0   # s entre HEARTBEATs do coordenador
FAILURE_TIMEOUT = 4.0      # s sem heartbeat => considerar coordenador morto
ELECTION_TIMEOUT = 2.0     # s esperando OK de IDs maiores
COORDINATOR_WAIT = 4.0     # s esperando anuncio apos receber OK


class BullyNode:
    def __init__(self, node_id: int, peers: PeerRegistry) -> None:
        self.id = node_id
        self.peers = peers
        self.clock = LamportClock()  # timestamps nos logs; nao e requisito do Bully
        self.log = setup_logging(node_id)

        self.lock = threading.Lock()
        self.coordinator: int | None = None
        self.election_running = False
        self.got_ok = threading.Event()          # algum ID maior respondeu OK
        self.got_coordinator = threading.Event() # anuncio chegou
        self.last_heartbeat = time.monotonic()   # monotonic: imune a ajuste de relogio
        self.alive = True

    # ------------------------------------------------------------------ #
    # Recepcao de mensagens (threads de conexao TCP)                      #
    # ------------------------------------------------------------------ #
    def on_message(self, msg: dict) -> None:
        if not self.alive:  # no "morto" ignora tudo (simula crash total)
            return
        self.clock.update(msg.get("ts", 0))
        mtype, sender = msg["type"], msg["sender"]

        if mtype == "ELECTION":
            # So recebo ELECTION de IDs MENORES (regra de envio do algoritmo).
            self.log.info("L=%02d | ELECTION de node-%d -> respondo OK e assumo a disputa",
                          self.clock.value, sender)
            self._send(sender, "OK")
            # Tomo a frente: se um menor achou o coordenador morto, eu
            # (maior que ele) tenho de disputar - senao a eleicao morre aqui.
            self.start_election(reason=f"ELECTION recebido de node-{sender}")

        elif mtype == "OK":
            self.log.info("L=%02d | OK de node-%d - existe alguem maior vivo, aguardo anuncio",
                          self.clock.value, sender)
            self.got_ok.set()

        elif mtype == "COORDINATOR":
            with self.lock:
                self.coordinator = sender
                self.election_running = False
                self.last_heartbeat = time.monotonic()
            self.got_coordinator.set()
            self.log.info("L=%02d | *** node-%d e o NOVO COORDENADOR ***",
                          self.clock.value, sender)

        elif mtype == "HEARTBEAT":
            with self.lock:
                # Aceito heartbeat de quem eu considero coordenador (ou de
                # um ID maior - cobre a janela em que o anuncio ainda nao
                # chegou ate mim, mas o lider novo ja esta batendo coracao).
                if self.coordinator in (None, sender) or sender > self.id:
                    self.coordinator = sender
                    self.last_heartbeat = time.monotonic()

    def _send(self, target: int, mtype: str) -> None:
        # retries=1: se o destino morreu, nao faz sentido insistir - a
        # AUSENCIA de resposta e informacao no Bully (timeout => morto).
        self.peers.send_to(
            target,
            {"type": mtype, "sender": self.id, "ts": self.clock.tick()},
            retries=1,
        )

    # ------------------------------------------------------------------ #
    # Maquina de eleicao                                                  #
    # ------------------------------------------------------------------ #
    def start_election(self, reason: str) -> None:
        with self.lock:
            if self.election_running:
                return  # ja ha eleicao minha em andamento; nao empilhar outra
            self.election_running = True
        # Eleicao roda em thread propria: quem chamou (thread de conexao ou
        # monitor) nao pode ficar bloqueado ELECTION_TIMEOUT segundos.
        threading.Thread(
            target=self._run_election, args=(reason,), daemon=True
        ).start()

    def _run_election(self, reason: str) -> None:
        self.log.info("### INICIANDO ELEICAO (motivo: %s) ###", reason)
        higher = [pid for pid in self.peers.others if pid > self.id]
        self.got_ok.clear()
        self.got_coordinator.clear()

        for pid in higher:
            self.log.info("L=%02d | ELECTION -> node-%d", self.clock.value, pid)
            self._send(pid, "ELECTION")

        # Caso 1: nao existe ninguem maior, OU ninguem maior respondeu.
        if not higher or not self.got_ok.wait(timeout=ELECTION_TIMEOUT):
            self._announce_victory()
            return

        # Caso 2: um maior respondeu OK - espero o anuncio dele.
        if not self.got_coordinator.wait(timeout=COORDINATOR_WAIT):
            # O maior morreu ANTES de anunciar (janela de falha real do
            # Bully). Reinicio a eleicao do zero.
            with self.lock:
                self.election_running = False
            self.log.info("anuncio nao chegou em %.1fs - REINICIANDO eleicao",
                          COORDINATOR_WAIT)
            self.start_election(reason="timeout aguardando COORDINATOR")
        else:
            with self.lock:
                self.election_running = False

    def _announce_victory(self) -> None:
        with self.lock:
            self.coordinator = self.id
            self.election_running = False
            self.last_heartbeat = time.monotonic()
        self.log.info("*** VENCI a eleicao: sou o novo coordenador (id=%d) ***", self.id)
        for pid in self.peers.others:
            self._send(pid, "COORDINATOR")

    # ------------------------------------------------------------------ #
    # Threads de fundo: heartbeat (lider) e monitor de falha (seguidores)  #
    # ------------------------------------------------------------------ #
    def _heartbeat_loop(self) -> None:
        while self.alive:
            with self.lock:
                am_leader = self.coordinator == self.id
            if am_leader:
                for pid in self.peers.others:
                    self._send(pid, "HEARTBEAT")
            time.sleep(HEARTBEAT_INTERVAL)

    def _monitor_loop(self) -> None:
        while self.alive:
            time.sleep(1.0)
            with self.lock:
                am_follower = self.coordinator is not None and self.coordinator != self.id
                stale = time.monotonic() - self.last_heartbeat > FAILURE_TIMEOUT
                in_election = self.election_running
                dead_coord = self.coordinator
            if am_follower and stale and not in_election:
                self.log.info("!!! coordenador node-%s SEM heartbeat ha > %.0fs - presumo falha !!!",
                              dead_coord, FAILURE_TIMEOUT)
                self.start_election(reason=f"timeout de heartbeat do node-{dead_coord}")

    def run(self, run_for: float, die_after: float | None) -> None:
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        threading.Thread(target=self._monitor_loop, daemon=True).start()

        # Bootstrap: todo no dispara uma eleicao ao nascer. Convergencia
        # garantida: o maior ID vence todas e anuncia uma vez so (as demais
        # morrem ao receber OK).
        time.sleep(1.5)  # deixa todos os servidores TCP no ar
        self.start_election(reason="bootstrap")

        start = time.monotonic()
        while time.monotonic() - start < run_for:
            if die_after is not None and time.monotonic() - start >= die_after and self.alive:
                # Simulacao de crash: paro de mandar/aceitar mensagens e saio.
                self.log.info("XXX SIMULANDO CRASH deste no (DIE_AFTER=%.0fs) XXX", die_after)
                self.alive = False
                return
            time.sleep(0.5)
        self.log.info("FIM | coordenador final segundo este no: node-%s", self.coordinator)


def main() -> None:
    node_id = int(os.environ["NODE_ID"])
    peers = PeerRegistry(os.environ["PEERS"], node_id)
    die_after = os.environ.get("DIE_AFTER")
    run_for = float(os.environ.get("RUN_FOR", "30"))

    node = BullyNode(node_id, peers)
    _, my_port = peers.address_of(node_id)
    server = MessageServer("0.0.0.0", my_port, node.on_message)
    server.start_in_background()
    node.log.info("servidor TCP escutando na porta %d", my_port)

    node.run(run_for=run_for, die_after=float(die_after) if die_after else None)


if __name__ == "__main__":
    main()
