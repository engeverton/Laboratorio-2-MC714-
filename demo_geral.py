#!/usr/bin/env python3
"""
demo_geral.py -- Execucao guiada e detalhada dos 3 algoritmos (MC714 T2).

FASES (espelham os blocos do roteiro do video):
  BLOCO 0/1  Abertura + arquitetura comum (cabecalho desta demo)
  BLOCO 2    Lamport           docker compose -f docker-compose.lamport.yml up
  BLOCO 3    Ricart-Agrawala   docker compose -f docker-compose.ricart.yml  up
  BLOCO 4    Bully             docker compose -f docker-compose.bully.yml   up
                               + kill automatico do node5 + down ao final
  BLOCO 5    Testes/veredito   panorama final com PASS/FAIL por invariante

Para CADA linha de log de CADA no, imprime:
  - a linha original (prefixada pelo no emissor);
  - CODIGO: arquivo::funcao que produziu a linha;
  - O QUE : a regra do algoritmo em execucao (IR1/IR2, casos A/B/C do RA,
            ELECTION/OK/COORDINATOR do Bully).

Uma CAIXA DE ROTEIRO no inicio de cada fase mostra em que bloco do video
estamos ([x] feito, [>] atual, [ ] pendente).

Decisoes de robustez (causa->efeito):
  - Toda a saida e os padroes de casamento sao ASCII PURO: elimina mojibake
    quando o console do host decodifica em cp1252/cp850 (causa do FAIL
    anterior: 'secao' virava lixo tipo 'seC'+0xC3-bytes e o coletor nao casava).
  - Popen com encoding='utf-8', errors='replace': mesmo que algum byte
    nao-ASCII apareca (ex.: mensagem do proprio compose), a decodificacao
    nunca quebra e nunca depende do locale do host.

Uso:
    python3 demo_geral.py            # via Docker (isolamento real por conteiner)
    python3 demo_geral.py --local    # fallback sem Docker (processos localhost)

Saida: 0 = todas as fases OK; 1 = invariante violado ou falha de orquestracao.
"""

import argparse
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from collections import Counter, defaultdict
from datetime import datetime

ROOT = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(ROOT, "src")

LARGURA = 100
COMPOSE = ["docker", "compose", "--ansi", "never"]

# Timeouts de orquestracao (segundos) -- explicitos e centralizados.
TIMEOUT_FASE_LAMPORT = 90
TIMEOUT_FASE_RICART = 150
TIMEOUT_FASE_BULLY = 180
BULLY_ESPERA_POS_BOOT = 4.0     # tempo com node5 lider antes do kill
BULLY_ESPERA_POS_CONV = 5.0     # tempo apos convergencia antes do down


# ===========================================================================
# Impressao estruturada (ASCII puro)
# ===========================================================================

def banner(titulo: str, ch: str = "=") -> None:
    print()
    print(ch * LARGURA)
    print(f"{ch*2} {titulo}")
    print(ch * LARGURA)


def marco(texto: str) -> None:
    print()
    print(">>>> MARCO: " + texto + " <<<<")
    print()


def narrar(texto: str) -> None:
    print(f"    -- {texto}")


def anotar(codigo: str, explicacao: str) -> None:
    print(f"        +- CODIGO : {codigo}")
    print(f"        +- O QUE  : {explicacao}")


# ===========================================================================
# Caixa de progresso do roteiro do video (Blocos 0..5)
# ===========================================================================

BLOCOS_ROTEIRO = [
    ("Bloco 0", "Abertura (nomes/RAs, escopo)"),
    ("Bloco 1", "Arquitetura comum (TCP, framing, threads)"),
    ("Bloco 2", "Relogio de Lamport"),
    ("Bloco 3", "Exclusao mutua Ricart-Agrawala"),
    ("Bloco 4", "Eleicao Bully + crash do lider"),
    ("Bloco 5", "Testes, invariantes e fechamento"),
]


def caixa_roteiro(bloco_atual: int) -> None:
    """Imprime a caixa 'voce esta aqui' do roteiro.

    bloco_atual: indice em BLOCOS_ROTEIRO. Blocos anteriores = [x],
    o atual = [>], posteriores = [ ].
    """
    interno = LARGURA - 4
    print("+" + "-" * (LARGURA - 2) + "+")
    titulo = f"ROTEIRO DO VIDEO - VOCE ESTA AQUI: {BLOCOS_ROTEIRO[bloco_atual][0].upper()}"
    print("| " + titulo.ljust(interno) + " |")
    print("+" + "-" * (LARGURA - 2) + "+")
    for i, (nome, desc) in enumerate(BLOCOS_ROTEIRO):
        estado = "[x]" if i < bloco_atual else ("[>]" if i == bloco_atual else "[ ]")
        print("| " + f"{estado} {nome}: {desc}".ljust(interno) + " |")
    print("+" + "-" * (LARGURA - 2) + "+")


# ===========================================================================
# Tabela de anotacao: padrao de log -> (arquivo::funcao, explicacao)
# Padroes 100%% ASCII, casando exatamente o que os nos emitem apos a
# transliteracao do codigo-fonte.
# ===========================================================================

ANOTACOES: dict[str, list[tuple[re.Pattern, str, str]]] = {
    "lamport": [
        (re.compile(r"servidor TCP escutando"),
         "src/common/messaging.py :: MessageServer.start_in_background()",
         "ThreadingTCPServer no ar ANTES de qualquer envio - cada conexao que "
         "chegar ganha uma thread (_LineHandler.handle le JSON por linha)."),
        (re.compile(r"EVENTO interno"),
         "src/lamport/node.py :: main() -> clock.tick()",
         "Regra IR1 do Lamport: evento local => C = C + 1 (incremento atomico "
         "sob Lock em src/common/clock.py)."),
        (re.compile(r"ENVIO msg"),
         "src/lamport/node.py :: main() -> clock.tick() + peers.send_to()",
         "IR1 de novo (envio tambem e evento); o timestamp viaja DENTRO da "
         "mensagem JSON via socket TCP (send_message: connect->sendall->close)."),
        (re.compile(r"RECEBI msg"),
         "src/common/messaging.py :: _LineHandler.handle -> src/lamport/node.py :: on_message -> clock.update()",
         "Regra IR2: C = max(C_local, ts_remoto) + 1. Compare 'local_antes' com "
         "o L= do prefixo: o relogio SALTA se o remetente estava a frente."),
        (re.compile(r"FIM \(valor final"),
         "src/lamport/node.py :: main() [fim do laco + janela de drenagem]",
         "Valor final do relogio deste no. Nos diferentes terminam com valores "
         "diferentes - so a ORDEM causal e garantida, nao um tempo comum."),
    ],
    "ricart": [
        (re.compile(r"servidor TCP escutando"),
         "src/common/messaging.py :: MessageServer.start_in_background()",
         "Mesma camada de transporte da Fase 1 - reuso do modulo common/."),
        (re.compile(r"QUERO a SC"),
         "src/ricart_agrawala/node.py :: request_cs()",
         "tick() e estado (requesting, my_req_ts, pending_replies) nascem "
         "ATOMICOS sob Condition; depois broadcast de REQUEST(ts,id) a todos "
         "os N-1 - inicio das 2(N-1) mensagens por entrada."),
        (re.compile(r"REQUEST\(ts=\d+\) de node-\d+ ADIADO"),
         "src/ricart_agrawala/node.py :: _handle_request() [casos B/C-adiar]",
         "Estou na SC OU meu pedido (ts,id) e mais antigo => resposta vai para "
         "a fila 'deferred'. O remetente ficara bloqueado em wait() ate eu sair."),
        (re.compile(r"REPLY para node-"),
         "src/ricart_agrawala/node.py :: _send_reply() [caso A/C-ceder ou liberacao de adiado]",
         "Permissao concedida. Enviada FORA do lock (decidir sob lock, fazer "
         "I/O fora dele - evita contencao/deadlock)."),
        (re.compile(r"REPLY de node-\d+ recebido"),
         "src/ricart_agrawala/node.py :: _handle_reply()",
         "pending_replies.discard(remetente); quando esvazia, notify_all() "
         "acorda a thread principal parada em cond.wait()."),
        (re.compile(r"ENTREI na secao critica"),
         "src/ricart_agrawala/node.py :: critical_section() [apos cond.wait retornar]",
         "Recebi TODOS os N-1 REPLYs => safety garantida pela ordem total "
         "(ts,id): duas permissoes cruzadas simultaneas sao contraditorias."),
        (re.compile(r"SAINDO da secao critica"),
         "src/ricart_agrawala/node.py :: release_cs()",
         "PASSO CRITICO: esvazia 'deferred' e envia os REPLYs adiados - sem "
         "isto, deadlock global (todos esperando permissao que nunca sai)."),
        (re.compile(r"FIM \| relogio final"),
         "src/ricart_agrawala/node.py :: main()",
         "No terminou suas rodadas e drenou pedidos pendentes dos outros."),
    ],
    "bully": [
        (re.compile(r"servidor TCP escutando"),
         "src/common/messaging.py :: MessageServer.start_in_background()",
         "Transporte identico as fases anteriores (mesmo common/)."),
        (re.compile(r"INICIANDO ELEICAO \(motivo: bootstrap\)"),
         "src/bully/node.py :: run() -> start_election() -> _run_election() [thread propria]",
         "Todo no convoca eleicao ao nascer. Convergencia: o maior ID vence "
         "todas; eleicoes simultaneas sao o cenario da Lista 6 Q24."),
        (re.compile(r"INICIANDO ELEICAO \(motivo: timeout"),
         "src/bully/node.py :: _monitor_loop() -> start_election()",
         "Detector de falha disparou: time.monotonic() - last_heartbeat > "
         "FAILURE_TIMEOUT (4s). Timeout e o UNICO detector possivel em sistema "
         "assincrono - e e falivel por natureza."),
        (re.compile(r"ELECTION -> node-"),
         "src/bully/node.py :: _run_election() -> _send('ELECTION')",
         "ELECTION vai SOMENTE para IDs maiores (regra do valentao). "
         "retries=1: destino morto => a ausencia de resposta E a informacao."),
        (re.compile(r"ELECTION de node-"),
         "src/bully/node.py :: on_message() [tipo ELECTION]",
         "Recebi de um ID menor => respondo OK (ele desiste) E inicio minha "
         "propria eleicao - e assim que a disputa 'sobe' ate o maior vivo."),
        (re.compile(r"OK de node-"),
         "src/bully/node.py :: on_message() [tipo OK] -> got_ok.set()",
         "Existe alguem maior vivo. Desisto de vencer e aguardo o anuncio "
         "(com timeout COORDINATOR_WAIT: se o maior morrer agora, recomeco)."),
        (re.compile(r"VENCI a eleicao"),
         "src/bully/node.py :: _announce_victory()",
         "Nenhum OK dentro de ELECTION_TIMEOUT (2s) => sou o maior vivo. "
         "Difundo COORDINATOR a todos; anuncios repetidos sao idempotentes."),
        (re.compile(r"e o NOVO COORDENADOR"),
         "src/bully/node.py :: on_message() [tipo COORDINATOR]",
         "Aceito o anuncio: coordinator=remetente, reseto last_heartbeat. "
         "A partir daqui este no volta a monitorar heartbeats do novo lider."),
        (re.compile(r"SEM heartbeat"),
         "src/bully/node.py :: _monitor_loop()",
         "4s sem HEARTBEAT do lider => presumo crash (fail-stop) e convoco "
         "eleicao. HEARTBEATs em si nao sao logados para nao inundar a saida."),
        (re.compile(r"SIMULANDO CRASH"),
         "src/bully/node.py :: run() [ramo DIE_AFTER]",
         "alive=False: o no para de responder - indistinguivel, para os "
         "outros, de um kill -9."),
        (re.compile(r"FIM \| coordenador final"),
         "src/bully/node.py :: run() [fim de RUN_FOR]",
         "Visao final DESTE no. O invariante de acordo exige que todos os "
         "sobreviventes apontem o MESMO lider."),
    ],
}

# Marcos: primeira ocorrencia de cada padrao dispara um banner destacado.
MARCOS: dict[str, list[tuple[re.Pattern, str]]] = {
    "lamport": [
        (re.compile(r"RECEBI msg #1"),
         "Primeira mensagem entregue via TCP - IR2 em acao (observe o salto do relogio)"),
    ],
    "ricart": [
        (re.compile(r"QUERO a SC"),
         "Inicio da DISPUTA: REQUESTs concorrentes serao ordenados pelo par (timestamp, id)"),
        (re.compile(r"ENTREI na secao critica \(rodada 1\)"),
         "Primeira entrada na SC - o vencedor recebeu todos os N-1 REPLYs"),
        (re.compile(r"ADIADO"),
         "Primeiro deferimento: um no SEGUROU a permissao (esta na SC ou tem pedido mais antigo)"),
    ],
    "bully": [
        (re.compile(r"VENCI a eleicao: sou o novo coordenador \(id=5\)"),
         "BOOTSTRAP CONCLUIDO: node-5 (maior id) e o coordenador e passa a difundir HEARTBEAT"),
        (re.compile(r"SEM heartbeat"),
         "FALHA DETECTADA por timeout - comeca a recuperacao"),
        (re.compile(r"VENCI a eleicao: sou o novo coordenador \(id=4\)"),
         "RECUPERACAO CONCLUIDA: node-4 assumiu (maior id VIVO)"),
    ],
}


# ===========================================================================
# Coleta de estatisticas por fase (alimenta o panorama)
# ===========================================================================

class Estatisticas:
    def __init__(self) -> None:
        self.linhas: list[str] = []
        self.contadores: Counter = Counter()
        self.por_no: defaultdict = defaultdict(Counter)
        self.timeline_sc: list[tuple[float, int, str]] = []
        self.recebimentos: list[tuple[int, int]] = []
        self.relogio_final: dict[int, int] = {}
        self.coordenadores: list[tuple[str, str]] = []
        self.visao_final: dict[int, int] = {}
        self.t_crash: float | None = None
        self.t_deteccao: float | None = None
        self.t_novolider: float | None = None

    def ingerir(self, linha: str) -> None:
        self.linhas.append(linha)
        m_no = re.search(r"\[node-(\d+)\]", linha)
        no = int(m_no.group(1)) if m_no else -1
        m_hora = re.match(r"(\d\d:\d\d:\d\d\.\d\d\d)", linha)
        t = _hms(m_hora.group(1)) if m_hora else None

        for chave, padrao in [
            ("EVENTO_INTERNO", r"EVENTO interno"), ("ENVIO", r"ENVIO msg"),
            ("RECEBIMENTO", r"RECEBI msg"), ("REQUEST", r"QUERO a SC"),
            ("REPLY_ENVIADO", r"REPLY para"), ("REPLY_RECEBIDO", r"REPLY de"),
            ("ADIADO", r"ADIADO"), ("SC_ENTRADA", r"ENTREI na secao"),
            ("SC_SAIDA", r"SAINDO da secao"), ("ELECTION_ENVIADA", r"ELECTION -> "),
            ("ELECTION_RECEBIDA", r"ELECTION de node"), ("OK", r"OK de node"),
            ("VITORIA", r"VENCI a eleicao"), ("ANUNCIO_ACEITO", r"NOVO COORDENADOR"),
            ("DETECCAO_FALHA", r"SEM heartbeat"), ("CRASH", r"SIMULANDO CRASH"),
        ]:
            if re.search(padrao, linha):
                self.contadores[chave] += 1
                self.por_no[no][chave] += 1

        m = re.search(r"L=(\d+) \| RECEBI msg #\d+ de node-\d+ \(ts_remoto=(\d+)", linha)
        if m:
            self.recebimentos.append((int(m.group(1)), int(m.group(2))))
        m = re.search(r"L=(\d+) \| FIM", linha)
        if m and no > 0:
            self.relogio_final[no] = int(m.group(1))
        if t is not None and re.search(r"(ENTREI|SAINDO) [nd]a secao critica", linha):
            self.timeline_sc.append((t, no, "ENTREI" if "ENTREI" in linha else "SAINDO"))
        if "SIMULANDO CRASH" in linha and t is not None:
            self.t_crash = t
        if "SEM heartbeat" in linha and t is not None and self.t_deteccao is None:
            self.t_deteccao = t
        if "sou o novo coordenador (id=4)" in linha and t is not None:
            self.t_novolider = t
        if re.search(r"VENCI|NOVO COORDENADOR|SEM heartbeat|CRASH", linha) and m_hora:
            self.coordenadores.append((m_hora.group(1), linha.split("] ", 1)[-1]))
        m = re.search(r"\[node-(\d+)\] FIM \| coordenador final segundo este no: node-(\d+)", linha)
        if m:
            self.visao_final[int(m.group(1))] = int(m.group(2))


def _hms(hms: str) -> float:
    t = datetime.strptime(hms, "%H:%M:%S.%f")
    return t.hour * 3600 + t.minute * 60 + t.second + t.microsecond / 1e6


# ===========================================================================
# Anotacao de uma linha de log
# ===========================================================================

def processar_linha(fase: str, origem: str, linha: str,
                    est: Estatisticas, marcos_vistos: set[str]) -> None:
    linha = linha.rstrip()
    if not linha:
        return
    est.ingerir(linha)
    print(f"{origem:<8}| {linha}")

    for padrao, codigo, explicacao in ANOTACOES[fase]:
        if padrao.search(linha):
            anotar(codigo, explicacao)
            break

    for padrao, texto in MARCOS[fase]:
        if padrao.pattern not in marcos_vistos and padrao.search(linha):
            marcos_vistos.add(padrao.pattern)
            marco(texto)
            break


# ===========================================================================
# Execucao de uma fase -- modo DOCKER
# Cada no roda em um CONTEINER isolado (PID/namespace/rede proprios); a unica
# via de comunicacao entre eles e a rede bridge do Compose -- e exatamente a
# independencia que queremos evidenciar.
# ===========================================================================

def rodar_fase_docker(fase: str, compose_file: str, timeout: float,
                      gancho_bully: bool = False) -> Estatisticas:
    est = Estatisticas()
    marcos_vistos: set[str] = set()
    cmd = COMPOSE + ["-f", compose_file, "up", "--no-color"]
    narrar(f"executando: {' '.join(cmd)}")
    narrar("cada servico nodeN = 1 conteiner python:3.12-slim independente; "
           "codigo montado por volume; comunicacao SO via TCP na rede bridge")
    # encoding/errors explicitos: a decodificacao NUNCA depende do locale do
    # host (causa raiz do mojibake que quebrava o coletor de eventos).
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, bufsize=1,
                            encoding="utf-8", errors="replace")

    estado_bully = {"lider5_visto_em": None, "kill_feito": False,
                    "lider4_visto_em": None, "down_agendado": False}
    fim = time.monotonic() + timeout
    try:
        assert proc.stdout is not None
        for bruto in proc.stdout:
            if time.monotonic() > fim:
                narrar("TIMEOUT da fase - encerrando compose")
                break
            # Formato do compose: "node1  | <linha do app>"
            if "|" in bruto:
                origem, linha = bruto.split("|", 1)
                origem, linha = origem.strip(), linha.strip()
            else:
                origem, linha = "compose", bruto.strip()
                if any(s in linha for s in ("Attaching", "Created", "Started",
                                            "Stopped", "Removed", "Container",
                                            "Network")):
                    narrar(f"[compose] {linha}")
                    continue
            processar_linha(fase, origem, linha, est, marcos_vistos)

            if gancho_bully:
                _gancho_bully(compose_file, linha, estado_bully, est)
                if estado_bully["down_agendado"]:
                    break
    finally:
        narrar("derrubando conteineres: docker compose down")
        subprocess.run(COMPOSE + ["-f", compose_file, "down", "--timeout", "2"],
                       cwd=ROOT, capture_output=True)
        proc.terminate()
    return est


def _gancho_bully(compose_file: str, linha: str, st: dict, est: Estatisticas) -> None:
    """Orquestra o cenario de falha: espera o bootstrap, mata o node5,
    espera a convergencia e agenda o down."""
    if "sou o novo coordenador (id=5)" in linha and st["lider5_visto_em"] is None:
        st["lider5_visto_em"] = time.monotonic()
        narrar(f"orquestrador: node5 e lider; kill em {BULLY_ESPERA_POS_BOOT:.0f}s "
               "para demonstrar deteccao de falha")

        def matar() -> None:
            time.sleep(BULLY_ESPERA_POS_BOOT)
            marco("ORQUESTRADOR EXECUTA: docker compose kill node5 (SIGKILL - crash real, "
                  "sem shutdown limpo)")
            est.t_crash = time.monotonic()  # marcado pelo orquestrador (no morre mudo)
            subprocess.run(COMPOSE + ["-f", compose_file, "kill", "node5"],
                           cwd=ROOT, capture_output=True)
            st["kill_feito"] = True
        threading.Thread(target=matar, daemon=True).start()

    if st["kill_feito"] and "sou o novo coordenador (id=4)" in linha \
            and st["lider4_visto_em"] is None:
        st["lider4_visto_em"] = time.monotonic()
        est.t_novolider = time.monotonic()

        def encerrar() -> None:
            time.sleep(BULLY_ESPERA_POS_CONV)
            st["down_agendado"] = True
        threading.Thread(target=encerrar, daemon=True).start()


# ===========================================================================
# Execucao de uma fase -- modo LOCAL (fallback sem Docker)
# Mesmos modulos, processos separados em localhost. A independencia aqui e
# de PROCESSO (nao de conteiner); a comunicacao continua 100%% via TCP.
# ===========================================================================

CENARIOS_LOCAIS = {
    "lamport": dict(modulo="lamport.node", n=3, base=17600,
                    env={"NUM_EVENTS": "3"}, extra={}),
    "ricart":  dict(modulo="ricart_agrawala.node", n=3, base=17700,
                    env={"NUM_CS": "2", "CS_DURATION": "0.8"}, extra={}),
    "bully":   dict(modulo="bully.node", n=5, base=17800,
                    env={"RUN_FOR": "25"}, extra={5: {"DIE_AFTER": "8"}}),
}


def rodar_fase_local(fase: str, timeout: float) -> Estatisticas:
    cfg = CENARIOS_LOCAIS[fase]
    est = Estatisticas()
    marcos_vistos: set[str] = set()
    peers = ",".join(f"{i}:127.0.0.1:{cfg['base'] + i}" for i in range(1, cfg["n"] + 1))
    narrar(f"{cfg['n']} processos python -m {cfg['modulo']} em localhost (PEERS={peers})")

    procs = []
    for i in range(1, cfg["n"] + 1):
        env = os.environ.copy()
        env.update({"NODE_ID": str(i), "PEERS": peers, "PYTHONPATH": SRC,
                    "PYTHONIOENCODING": "utf-8"})
        env.update(cfg["env"])
        env.update(cfg["extra"].get(i, {}))
        procs.append(subprocess.Popen([sys.executable, "-u", "-m", cfg["modulo"]],
                                      cwd=SRC, env=env, stdout=subprocess.PIPE,
                                      stderr=subprocess.STDOUT, text=True, bufsize=1,
                                      encoding="utf-8", errors="replace"))

    trava = threading.Lock()

    def bombear(p: subprocess.Popen, idx: int) -> None:
        assert p.stdout is not None
        for lin in p.stdout:
            with trava:  # serializa a impressao anotada entre leitores
                processar_linha(fase, f"node{idx}", lin, est, marcos_vistos)

    leitores = [threading.Thread(target=bombear, args=(p, i + 1), daemon=True)
                for i, p in enumerate(procs)]
    for t in leitores:
        t.start()
    fim = time.monotonic() + timeout
    for p in procs:
        try:
            p.wait(timeout=max(1.0, fim - time.monotonic()))
        except subprocess.TimeoutExpired:
            p.kill()
    for t in leitores:
        t.join(timeout=5)
    return est


# ===========================================================================
# Panoramas por fase: contadores + timeline + veredito do invariante
# ===========================================================================

def panorama_lamport(est: Estatisticas) -> bool:
    banner("PANORAMA GERAL - FASE 1 (LAMPORT)", "-")
    print(f"  Eventos internos: {est.contadores['EVENTO_INTERNO']}   "
          f"Envios: {est.contadores['ENVIO']}   Recebimentos: {est.contadores['RECEBIMENTO']}")
    print("  Relogio final por no:",
          {f"node-{k}": v for k, v in sorted(est.relogio_final.items())} or "(nao capturado)")
    if est.recebimentos:
        salto_max = max(l - t for l, t in est.recebimentos)
        print(f"  Maior 'salto' de relogio num recebimento (efeito do max da IR2): +{salto_max}")
    viol = [(l, t) for l, t in est.recebimentos if l <= t]
    print(f"  INVARIANTE Clock Condition (L_recv > ts_envio) em {len(est.recebimentos)} "
          f"recebimentos: {'OK - zero violacoes' if not viol else f'VIOLADO: {viol}'}")
    print("  Leitura: valores finais DIFERENTES entre nos sao esperados - Lamport da "
          "ordem causal, nao relogio comum.")
    return not viol and len(est.recebimentos) >= 6


def panorama_ricart(est: Estatisticas) -> bool:
    banner("PANORAMA GERAL - FASE 2 (RICART-AGRAWALA)", "-")
    print(f"  REQUESTs: {est.contadores['REQUEST']}   REPLYs enviados: "
          f"{est.contadores['REPLY_ENVIADO']}   Deferimentos (ADIADO): {est.contadores['ADIADO']}")
    print(f"  Entradas na SC: {est.contadores['SC_ENTRADA']}   "
          f"Saidas: {est.contadores['SC_SAIDA']}")
    eventos = sorted(est.timeline_sc, key=lambda e: (e[0], 0 if e[2] == "SAINDO" else 1))
    print("  Ordem de posse da SC:",
          " -> ".join(f"node-{no}" for _, no, k in eventos if k == "ENTREI") or "(vazia)")
    sobrep, dentro = False, None
    for t, no, k in eventos:
        if k == "ENTREI":
            if dentro is not None:
                sobrep = True
                print(f"  !! sobreposicao: node-{no} entrou com node-{dentro} dentro (t={t:.3f})")
            dentro = no
        else:
            dentro = None
    esperado = est.contadores["SC_ENTRADA"] == est.contadores["SC_SAIDA"] > 0
    print(f"  INVARIANTE exclusao mutua (tempo fisico): "
          f"{'OK - zero sobreposicoes' if (not sobrep and esperado) else 'VIOLADO/INCOMPLETO'}")
    print("  Custo teorico confirmavel: 2(N-1) mensagens por entrada - com N=3, "
          "4 mensagens por posse da SC (2 REQUEST recebidos + 2 REPLY).")
    return (not sobrep) and esperado


def panorama_bully(est: Estatisticas) -> bool:
    banner("PANORAMA GERAL - FASE 3 (BULLY)", "-")
    print(f"  ELECTIONs enviadas: {est.contadores['ELECTION_ENVIADA']}   "
          f"OKs: {est.contadores['OK']}   Vitorias anunciadas: {est.contadores['VITORIA']}   "
          f"Anuncios aceitos: {est.contadores['ANUNCIO_ACEITO']}")
    print("  Linha do tempo da lideranca:")
    for hora, ev in est.coordenadores[:14]:
        print(f"    {hora}  {ev}")
    if est.t_crash and est.t_novolider:
        print(f"  Latencia de recuperacao (kill -> novo lider anunciado): "
              f"{est.t_novolider - est.t_crash:.1f}s "
              "(~ FAILURE_TIMEOUT 4s + fase do monitor + ELECTION_TIMEOUT 2s)")
    if est.visao_final:
        unanime = len(set(est.visao_final.values())) == 1 and 4 in set(est.visao_final.values())
        print(f"  Visao final por sobrevivente: "
              f"{ {f'node-{k}': f'node-{v}' for k, v in sorted(est.visao_final.items())} }")
        print(f"  INVARIANTE acordo (todos -> node-4): {'OK' if unanime else 'VIOLADO'}")
        return unanime
    # Modo docker: RUN_FOR=600, nos nao imprimem FIM antes do down -- o
    # veredito usa a convergencia observada (vitoria do 4 + aceitacao).
    convergiu = est.t_novolider is not None and est.contadores["ANUNCIO_ACEITO"] >= 1
    print(f"  INVARIANTE acordo (node-4 venceu e foi aceito pelos sobreviventes): "
          f"{'OK' if convergiu else 'VIOLADO/NAO OBSERVADO'}")
    print("  Nota: vitorias repetidas do node-5 no bootstrap = eleicoes simultaneas "
          "convergindo (Lista 6 Q24); anuncio e idempotente.")
    return convergiu


# ===========================================================================
# main
# ===========================================================================

def main() -> int:
    ap = argparse.ArgumentParser(description="Demo geral dos 3 algoritmos, com anotacao passo a passo")
    ap.add_argument("--local", action="store_true",
                    help="fallback sem Docker: mesmos modulos, processos em localhost")
    args = ap.parse_args()

    usar_docker = not args.local
    if usar_docker and shutil.which("docker") is None:
        print("docker nao encontrado no PATH - use --local ou instale o Docker.")
        return 1

    modo = "DOCKER (1 conteiner por no - isolamento real de processo/rede)" \
        if usar_docker else "LOCAL (1 processo por no em localhost)"

    # ------------------------- BLOCO 0 + BLOCO 1 -------------------------
    banner("DEMO GERAL - MC714 TRABALHO 2")
    caixa_roteiro(0)
    print(f"  Modo de execucao : {modo}")
    print("  Autores          : Maria Eduarda Xavier Messias (183611), "
          "Everton Mendes de Almeida (260426)")
    print("  Fases            : 1) Lamport  2) Ricart-Agrawala  3) Bully com kill do lider")
    print()
    caixa_roteiro(1)
    print("  Transporte       : sockets TCP, JSON por linha (src/common/messaging.py)")
    print("  Relogio logico   : src/common/clock.py (IR1=tick, IR2=update, sob Lock)")
    print("  Cada linha de log vira anotada com o arquivo::funcao de origem e a regra em execucao.")

    resultados: dict[str, bool] = {}

    # ----------------------------- BLOCO 2 -----------------------------
    banner("FASE 1/3 - RELOGIO LOGICO DE LAMPORT (3 nos)")
    caixa_roteiro(2)
    narrar("objetivo: ver IR1 nos eventos/envios e IR2 (salto do max) nos recebimentos")
    est = (rodar_fase_docker("lamport", "docker-compose.lamport.yml", TIMEOUT_FASE_LAMPORT)
           if usar_docker else rodar_fase_local("lamport", TIMEOUT_FASE_LAMPORT))
    resultados["Lamport"] = panorama_lamport(est)

    # ----------------------------- BLOCO 3 -----------------------------
    banner("FASE 2/3 - EXCLUSAO MUTUA RICART-AGRAWALA (3 nos x 2 entradas)")
    caixa_roteiro(3)
    narrar("objetivo: 3 REQUESTs concorrentes ordenados por (ts,id); deferimento; "
           "liberacao dos adiados na saida da SC")
    est = (rodar_fase_docker("ricart", "docker-compose.ricart.yml", TIMEOUT_FASE_RICART)
           if usar_docker else rodar_fase_local("ricart", TIMEOUT_FASE_RICART))
    resultados["Ricart-Agrawala"] = panorama_ricart(est)

    # ----------------------------- BLOCO 4 -----------------------------
    banner("FASE 3/3 - ELEICAO BULLY (5 nos) + CRASH DO COORDENADOR")
    caixa_roteiro(4)
    if usar_docker:
        narrar("o orquestrador vai executar 'docker compose kill node5' apos o bootstrap - "
               "SIGKILL num conteiner isolado = crash fail-stop de verdade")
        est = rodar_fase_docker("bully", "docker-compose.bully.yml",
                                TIMEOUT_FASE_BULLY, gancho_bully=True)
    else:
        narrar("modo local: node5 se auto-derruba via DIE_AFTER=8s (mesmo efeito observavel)")
        est = rodar_fase_local("bully", TIMEOUT_FASE_BULLY)
    resultados["Bully"] = panorama_bully(est)

    # ----------------------------- BLOCO 5 -----------------------------
    banner("VEREDITO FINAL")
    caixa_roteiro(5)
    for nome, ok in resultados.items():
        print(f"  {nome:<18} {'PASS' if ok else 'FAIL'}")
    todos = all(resultados.values())
    print(f"\n  {'TODAS AS FASES OK' if todos else 'HA FASES COM FALHA'}")
    return 0 if todos else 1


if __name__ == "__main__":
    sys.exit(main())
