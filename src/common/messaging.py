"""
Camada de transporte: troca de mensagens REAL via sockets TCP (stdlib pura).

Decisoes de projeto (e por que):

1. FRAMING "JSON por linha" (newline-delimited JSON).
   TCP e um fluxo de bytes, nao de mensagens: um recv() pode devolver meia
   mensagem ou duas mensagens grudadas. Precisamos de um delimitador. Como
   json.dumps() nunca produz '\n' (quebras viram '\\n' escapado), o byte
   0x0A e um delimitador seguro. socket.makefile() nos da readline() de
   graca, com buffer correto.

2. UMA CONEXAO POR MENSAGEM (connect -> send -> close).
   Alternativa seria manter conexoes persistentes em full-mesh, mas isso
   exige heartbeats de socket, reconexao, deteccao de half-open... Para a
   escala deste trabalho (5 nos, dezenas de mensagens), o custo do handshake
   TCP e irrelevante e o ganho em simplicidade/robustez e enorme. Trade-off
   consciente: simplicidade > desempenho.

3. RETRY COM BACKOFF no envio.
   No Docker Compose os conteineres sobem "ao mesmo tempo", mas nao em
   ordem deterministica. Se o no 1 tentar falar com o no 3 antes de o
   servidor do no 3 dar bind(), a conexao e recusada. `depends_on` do
   Compose so espera o conteiner INICIAR, nao a aplicacao escutar; a
   solucao robusta e a propria aplicacao tolerar e re-tentar.

4. SERVIDOR THREAD-POR-CONEXAO via socketserver.ThreadingTCPServer.
   Cada conexao que chega ganha uma thread que le linhas e repassa cada
   mensagem decodificada para um callback (handler) do algoritmo. E o
   modelo concorrente mais simples da stdlib e suficiente aqui - o gargalo
   do trabalho e didatico, nao de throughput.
"""

import json
import logging
import socket
import socketserver
import threading
import time
from typing import Callable, Optional

log = logging.getLogger("messaging")

# Tipo do callback que os algoritmos registram: recebe o dict da mensagem.
Handler = Callable[[dict], None]


def encode(msg: dict) -> bytes:
    """Serializa a mensagem: JSON compacto + '\n' de framing."""
    return (json.dumps(msg, separators=(",", ":")) + "\n").encode("utf-8")


class _LineHandler(socketserver.StreamRequestHandler):
    """
    Executado em uma thread propria para CADA conexao aceita.

    self.rfile e um file-like sobre o socket: readline() bloqueia ate
    chegar um '\n' completo, resolvendo a fragmentacao do TCP para nos.
    """

    def handle(self) -> None:
        for raw_line in self.rfile:  # itera linha a linha ate EOF (peer fechou)
            line = raw_line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                log.warning("mensagem malformada descartada: %r", line[:200])
                continue
            # self.server e o MessageServer; delega ao algoritmo.
            self.server.app_handler(msg)  # type: ignore[attr-defined]


class MessageServer(socketserver.ThreadingTCPServer):
    """
    Servidor TCP concorrente do no.

    allow_reuse_address=True seta SO_REUSEADDR: sem isso, reiniciar o no
    logo apos um crash falha com "Address already in use" enquanto o socket
    antigo esta em TIME_WAIT - classico em testes repetidos.

    daemon_threads=True: as threads de conexao morrem junto com o processo
    principal; sem isso, um sys.exit() ficaria pendurado esperando threads.
    """

    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, host: str, port: int, app_handler: Handler) -> None:
        super().__init__((host, port), _LineHandler)
        self.app_handler = app_handler

    def start_in_background(self) -> threading.Thread:
        """serve_forever() em thread daemon; retorna a thread (para join opcional)."""
        t = threading.Thread(target=self.serve_forever, name="tcp-server", daemon=True)
        t.start()
        return t


def send_message(
    host: str,
    port: int,
    msg: dict,
    retries: int = 30,
    base_delay: float = 0.2,
) -> bool:
    """
    Envia UMA mensagem para (host, port). Retorna True em sucesso.

    ConnectionRefusedError / timeout / DNS ainda nao resolvido (Docker DNS
    demora alguns ms para registrar o servico) => espera e tenta de novo.
    Backoff linear limitado e suficiente; exponencial seria overkill aqui.

    Depois que o destino MORRE de vez (cenario do Bully), o chamador deve
    usar retries baixo (ex.: 1) para nao travar - por isso o parametro.
    """
    data = encode(msg)
    for attempt in range(1, retries + 1):
        try:
            with socket.create_connection((host, port), timeout=2.0) as sock:
                sock.sendall(data)
            return True
        except OSError as exc:
            if attempt == retries:
                log.debug("envio para %s:%s falhou definitivo: %s", host, port, exc)
                return False
            time.sleep(min(base_delay * attempt, 2.0))
    return False


# ---------------------------------------------------------------------------
# Registro de peers: quem sao os outros nos e onde escutam.
# Formato da env var PEERS: "1:node1:5000,2:node2:5000,3:node3:5000"
#            (id : hostname : porta) - hostname e o nome do servico no
# Compose (o DNS interno do Docker resolve service name -> IP do conteiner).
# ---------------------------------------------------------------------------

class PeerRegistry:
    def __init__(self, peers_spec: str, self_id: int) -> None:
        self.self_id = self_id
        self.peers: dict[int, tuple[str, int]] = {}
        for entry in peers_spec.split(","):
            pid_s, host, port_s = entry.strip().split(":")
            self.peers[int(pid_s)] = (host, int(port_s))
        if self_id not in self.peers:
            raise ValueError(f"NODE_ID={self_id} ausente em PEERS={peers_spec}")

    @property
    def others(self) -> dict[int, tuple[str, int]]:
        """Todos os peers exceto eu mesmo (evita no mandar mensagem para si)."""
        return {pid: addr for pid, addr in self.peers.items() if pid != self.self_id}

    def address_of(self, pid: int) -> tuple[str, int]:
        return self.peers[pid]

    def send_to(self, pid: int, msg: dict, retries: int = 30) -> bool:
        host, port = self.peers[pid]
        return send_message(host, port, msg, retries=retries)

    def broadcast(self, msg: dict, retries: int = 30) -> None:
        """Envia para todos os OUTROS nos. Falha individual nao interrompe."""
        for pid in self.others:
            self.send_to(pid, msg, retries=retries)
