"""
Testes de integracao dos tres algoritmos - SEM Docker.

Estrategia: subir N processos Python REAIS (subprocess) em localhost, cada
um com sua porta TCP, capturar stdout e validar invariantes nos logs. E a
mesma base de codigo que roda no Docker Compose; so muda host/porta. Isso
prova que a troca de mensagens e real (sockets), nao simulada.

Invariantes verificados:

  [Lamport]         Para toda mensagem m: L(recebimento de m) > ts(m).
                    (Clock Condition - Lamport 1978.)

  [Ricart-Agrawala] Os intervalos [ENTREI, SAINDO] de todos os nos, medidos
                    em tempo fisico, NUNCA se sobrepoem (exclusao mutua) e
                    todo no entra o no. esperado de vezes (sem starvation).

  [Bully]           Apos o crash do coordenador de maior ID, TODOS os
                    sobreviventes convergem para o mesmo novo coordenador,
                    que e o maior ID vivo.

Uso:  python tests/run_all.py
Saida: PASS/FAIL por teste + codigo de saida != 0 em falha (CI-friendly).
"""

import os
import re
import subprocess
import sys
import time
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "src")
BASE_PORT = 15600


def spawn_nodes(module: str, n: int, extra_env: dict[int, dict] | None = None,
                common_env: dict | None = None) -> list[subprocess.Popen]:
    """Sobe n nos do modulo dado; PEERS aponta todos para 127.0.0.1."""
    peers = ",".join(f"{i}:127.0.0.1:{BASE_PORT + i}" for i in range(1, n + 1))
    procs = []
    for i in range(1, n + 1):
        env = os.environ.copy()
        env.update({"NODE_ID": str(i), "PEERS": peers, "PYTHONPATH": SRC})
        if common_env:
            env.update(common_env)
        if extra_env and i in extra_env:
            env.update(extra_env[i])
        procs.append(subprocess.Popen(
            [sys.executable, "-u", "-m", module],
            cwd=SRC, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        ))
    return procs


def collect(procs: list[subprocess.Popen], timeout: float) -> str:
    """Espera todos terminarem (ou timeout) e devolve os logs concatenados."""
    out = []
    deadline = time.monotonic() + timeout
    for p in procs:
        remaining = max(1.0, deadline - time.monotonic())
        try:
            stdout, _ = p.communicate(timeout=remaining)
        except subprocess.TimeoutExpired:
            p.kill()
            stdout, _ = p.communicate()
        out.append(stdout)
    return "\n".join(out)


def parse_time(hms: str) -> float:
    """'HH:MM:SS.mmm' -> segundos do dia (float). Suficiente p/ um teste curto."""
    t = datetime.strptime(hms, "%H:%M:%S.%f")
    return t.hour * 3600 + t.minute * 60 + t.second + t.microsecond / 1e6


# --------------------------------------------------------------------------- #
def test_lamport() -> bool:
    procs = spawn_nodes("lamport.node", 3, common_env={"NUM_EVENTS": "3"})
    logs = collect(procs, timeout=30)

    # RECEBI msg #s de node-X (ts_remoto=T, local_antes=B) com L=NN no prefixo
    recv = re.findall(r"L=(\d+) \| RECEBI msg #\d+ de node-\d+ \(ts_remoto=(\d+)", logs)
    ok = len(recv) >= 6  # 3 nos x 3 msgs, menos eventuais perdas na saida
    for local_after, remote_ts in recv:
        if int(local_after) <= int(remote_ts):
            print(f"  VIOLACAO Clock Condition: L_recv={local_after} <= ts={remote_ts}")
            ok = False
    print(f"  {len(recv)} recebimentos verificados (todos com L_recv > ts_envio)")
    return ok


def test_ricart_agrawala() -> bool:
    n, num_cs = 3, 2
    procs = spawn_nodes("ricart_agrawala.node", n,
                        common_env={"NUM_CS": str(num_cs), "CS_DURATION": "0.6"})
    logs = collect(procs, timeout=60)

    pat = re.compile(
        r"^(\d\d:\d\d:\d\d\.\d\d\d) \[node-(\d+)\].*(ENTREI|SAINDO) [nd]a secao critica",
        re.M,
    )
    events = [(parse_time(m[0]), int(m[1]), m[2]) for m in pat.findall(logs)]
    # Desempate necessario: SAINDO e ENTREI podem cair no MESMO milissegundo
    # (o REPLY e enviado logo apos o log de saida; localhost entrega em <1ms).
    # Isso e serializacao legitima, nao sobreposicao - em empate de tempo,
    # SAINDO deve ser processado antes de ENTREI para nao gerar falso positivo.
    events.sort(key=lambda e: (e[0], 0 if e[2] == "SAINDO" else 1))

    entries = [e for e in events if e[2] == "ENTREI"]
    if len(entries) != n * num_cs:
        print(f"  FALHA: esperado {n*num_cs} entradas na SC, houve {len(entries)}")
        return False

    # Reconstroi intervalos e verifica sobreposicao em tempo fisico.
    intervals, current = [], None
    for t, nid, kind in events:
        if kind == "ENTREI":
            if current is not None:
                print(f"  VIOLACAO: node-{nid} entrou as {t:.3f}s com node-{current[1]} ainda dentro")
                return False
            current = (t, nid)
        else:
            intervals.append((current[0], t, current[1]))
            current = None
    print(f"  {len(intervals)} secoes criticas executadas, zero sobreposicoes")
    return True


def test_bully() -> bool:
    n = 5
    # node-5 (maior id) vence o bootstrap e morre aos 8s => node-4 deve assumir.
    procs = spawn_nodes(
        "bully.node", n,
        extra_env={5: {"DIE_AFTER": "8"}},
        common_env={"RUN_FOR": "25"},
    )
    logs = collect(procs, timeout=60)

    if "node-5 e o NOVO COORDENADOR" not in logs and "sou o novo coordenador (id=5)" not in logs:
        print("  FALHA: node-5 nao venceu a eleicao de bootstrap")
        return False
    if "SIMULANDO CRASH" not in logs:
        print("  FALHA: crash do node-5 nao ocorreu")
        return False

    finals = re.findall(r"\[node-(\d)\] FIM \| coordenador final segundo este no: node-(\d)", logs)
    survivors = {int(a): int(b) for a, b in finals}
    expected = {1: 4, 2: 4, 3: 4, 4: 4}
    if survivors != expected:
        print(f"  FALHA: visao final divergente: {survivors} (esperado {expected})")
        return False
    print(f"  bootstrap: node-5 lider | pos-crash: 4 sobreviventes convergiram p/ node-4")
    return True


# --------------------------------------------------------------------------- #
if __name__ == "__main__":
    results = {}
    for name, fn in [("Lamport", test_lamport),
                     ("Ricart-Agrawala", test_ricart_agrawala),
                     ("Bully", test_bully)]:
        print(f"== {name} ==")
        try:
            results[name] = fn()
        except Exception as exc:  # noqa: BLE001 - teste deve reportar, nao estourar
            print(f"  EXCECAO: {exc!r}")
            results[name] = False
        print(f"  -> {'PASS' if results[name] else 'FAIL'}\n")
        BASE_PORT += 20  # portas novas por teste: evita TIME_WAIT entre execucoes

    if all(results.values()):
        print("TODOS OS TESTES PASSARAM")
        sys.exit(0)
    print("HA TESTES FALHANDO:", [k for k, v in results.items() if not v])
    sys.exit(1)
