# MC714 — Sistemas Distribuídos — 2º Trabalho

## Relógio lógico de Lamport, exclusão mútua Ricart-Agrawala e eleição de líder Bully sobre sockets TCP

**Instituto de Computação — UNICAMP — Prof. Luiz Fernando Bittencourt — 1s2026**

| Integrante | RA |
|---|---|
| Maria Eduarda Xavier Messias | 183611 |
| Everton Mendes de Almeida | 260426 |

- **Repositório GitHub:** `https://github.com/<usuario>/mc714-trabalho2` *(preencher após o push)*
- **Vídeo:** `https://drive.google.com/<link>` *(preencher após a gravação)*

---

## 1. O problema

Em um sistema distribuído não existe memória compartilhada nem relógio físico global. Três problemas fundamentais de coordenação surgem diretamente dessa limitação, e este trabalho implementa uma solução clássica para cada um:

1. **Ordenar eventos.** "O evento a aconteceu antes do evento b?" não tem resposta óbvia quando a e b ocorrem em máquinas diferentes com relógios diferentes. O **relógio lógico de Lamport** (1978) resolve o que é resolvível: uma ordem parcial consistente com a causalidade.

2. **Exclusão mútua.** N processos disputam um recurso que só admite um usuário por vez, sem coordenador central. O algoritmo de **Ricart-Agrawala** (1981) resolve por permissão distribuída, usando os timestamps de Lamport para ordenar os pedidos — os dois primeiros algoritmos deste trabalho se conectam aqui.

3. **Eleição de líder.** Vários algoritmos dependem de um coordenador; quando ele falha, os sobreviventes precisam concordar sobre um substituto. O algoritmo **Bully** (Garcia-Molina, 1982) elege sempre o processo vivo de maior identificador.

Os três problemas correspondem ao conteúdo de Coordenação do curso (Lista 6, questões 7, 15 e 19 a 26; Lista 5, questão 8) e ao capítulo 5 de van Steen & Tanenbaum [4].

## 2. Os algoritmos

### 2.1 Relógio lógico de Lamport

Lamport define a relação *happened-before* (→): (i) eventos do mesmo processo são ordenados pela ordem local; (ii) o envio de uma mensagem precede seu recebimento; (iii) a relação é transitiva. Um relógio lógico C atribui inteiros aos eventos respeitando a *Clock Condition*: se a → b, então C(a) < C(b). Duas regras bastam [1]:

- **IR1** — antes de todo evento local (inclusive envio): `C = C + 1`;
- **IR2** — ao receber mensagem com timestamp T: `C = max(C, T) + 1`.

A implicação vale só em uma direção: C(a) < C(b) **não** garante a → b (eventos podem ser concorrentes) — ponto cobrado na questão 15 da Lista 6. Para ordem **total**, desempata-se com o identificador do processo: o par (timestamp, id) ordena qualquer par de eventos, e é exatamente essa ordem total que o Ricart-Agrawala consome.

### 2.2 Exclusão mútua: Ricart-Agrawala

Sem coordenador e sem token: para entrar na seção crítica (SC), o processo i difunde `REQUEST(ts_i, i)` a todos e só entra após receber `REPLY` de **todos** os N−1 restantes — 2(N−1) mensagens por entrada [2]. Quem recebe `REQUEST(ts_j, j)` decide:

| Estado local de i | Ação |
|---|---|
| Não quer a SC e não está nela | `REPLY` imediato |
| Está na SC | Adia a resposta (fila de deferidos) |
| Também quer a SC | `REPLY` se `(ts_j, j) < (ts_i, i)`; senão, adia |

**Segurança:** dois processos na SC simultaneamente exigiriam que cada um tivesse respondido ao pedido pendente do outro, mas a comparação de pares `(ts, id)` é uma ordem total — as duas desigualdades opostas não podem valer ao mesmo tempo. **Justiça:** pedidos são atendidos na ordem global `(ts, id)`; um pedido novo carrega timestamp maior (IR1/IR2) e nunca ultrapassa um antigo. **Fraqueza (Lista 6, Q22):** a falha de *qualquer* processo bloqueia todos que aguardam seu `REPLY` — o algoritmo troca o ponto único de falha do esquema centralizado por N pontos de falha.

### 2.3 Eleição de líder: Bully

Premissas: identificadores únicos e conhecidos por todos; falhas do tipo *crash* (fail-stop); o líder deve ser o processo vivo de maior id [3]. Mensagens: `ELECTION` (enviada só aos ids maiores), `OK` ("há alguém maior vivo; aguarde") e `COORDINATOR` (anúncio do vencedor). Quem não recebe nenhum `OK` dentro do timeout se declara coordenador; quem recebe `OK` aguarda o anúncio e reinicia a eleição se ele não chegar (cobre a morte do candidato durante a disputa).

A detecção de falha usa *heartbeat*: o coordenador difunde `HEARTBEAT` a cada 1 s; um seguidor que fica mais de 4 s sem receber convoca eleição. Em um sistema assíncrono, timeout é o único detector possível, e ele é imperfeito por natureza: um falso positivo por lentidão de rede dispara uma eleição desnecessária — o algoritmo permanece correto, apenas gasta mensagens. Duas eleições simultâneas (Lista 6, Q24) também não quebram a corretude: ambas convergem para o mesmo maior id vivo, e anúncios duplicados são idempotentes.

## 3. Detalhes da implementação

### 3.1 Linguagem, bibliotecas e comunicação

- **Python 3.12, somente biblioteca padrão**: `socket`, `socketserver`, `threading`, `json`, `logging`, `os`, `time`. Zero dependências externas — nada a instalar, nada a compilar.
- **Troca de mensagens real por TCP**. Cada nó é simultaneamente servidor (recebe conexões) e cliente (abre conexões para enviar). Não há nenhuma forma de simulação por arquivo ou memória compartilhada.
- **Framing "JSON por linha"**: TCP entrega um fluxo de bytes, não mensagens; um `recv()` pode devolver meia mensagem ou duas grudadas. Cada mensagem é um objeto JSON serializado em linha única terminada por `\n` — como `json.dumps` escapa quebras internas, o byte `0x0A` é delimitador seguro, e `socket.makefile()` fornece `readline()` bufferizado.
- **Conexão por mensagem** (connect → send → close). Trade-off deliberado: abre-se mão do desempenho de conexões persistentes (irrelevante para dezenas de mensagens) em troca de eliminar toda a complexidade de reconexão e detecção de conexões meio-abertas.
- **Retry com backoff no envio**: contêineres do Compose sobem em ordem não determinística, e `depends_on` só garante que o contêiner iniciou, não que a aplicação já fez `bind()`. A robustez fica na aplicação. No Bully o envio usa `retries=1`: a ausência de resposta *é* informação (destino morto).

### 3.2 Arquitetura de componentes

```
┌────────────────────────── contêiner "nodeK" ──────────────────────────┐
│  node.py (algoritmo)                                                  │
│  ┌──────────────┐   estado protegido    ┌───────────────────────────┐ │
│  │ thread       │◄── por Lock/Condition ─►│ threads de conexão TCP    │ │
│  │ principal    │                       │ (1 por mensagem recebida) │ │
│  │ (protocolo)  │                       │ socketserver.Threading-   │ │
│  └──────┬───────┘                       │ TCPServer + handler       │ │
│         │ send_message()                └────────────▲──────────────┘ │
│  ┌──────▼────────────────────────────┐              │                 │
│  │ common/messaging.py               │        porta 5000/TCP          │
│  │ encode JSON+\n · retry · peers    │              │                 │
│  └───────────────────────────────────┘              │                 │
└──────────────────────────────────────────────────────┼─────────────────┘
                    rede bridge do Docker Compose ──────┘
              (DNS interno resolve node1..nodeN → IP do contêiner)
```

O código compartilhado vive em `src/common/`: `clock.py` (relógio de Lamport thread-safe), `messaging.py` (transporte + registro de peers) e `log_config.py` (logs com hora física em ms e valor do relógio lógico). Cada algoritmo é um pacote com um `node.py` autocontido.

Concorrência: o estado de cada protocolo é tocado pela thread principal e pelas threads de conexão. Todo acesso passa por `threading.Lock`/`Condition`; no Ricart-Agrawala, `Condition.wait()` implementa o bloqueio "esperar todos os REPLYs" e `notify_all()` acorda a thread principal quando o último chega. O incremento do relógio (`tick`) e o pedido de SC ficam na mesma seção crítica — separá-los abriria uma janela em que outra thread veria estado incompleto.

### 3.3 Ambiente de execução

Docker Compose local, um contêiner por nó, **sem build**: os três arquivos `docker-compose.*.yml` usam a imagem oficial `python:3.12-slim` com `./src` montado como volume somente-leitura e `command: python -u -m <pacote>.node` (o `-u` desliga o buffer de stdout — logs em tempo real na demonstração). A configuração de cada nó vem de variáveis de ambiente (`NODE_ID`, `PEERS`, parâmetros do cenário); `PEERS` usa os nomes de serviço do Compose, resolvidos pelo DNS interno da rede bridge. A falha de nó é simulada com `docker compose kill node5` (demonstração ao vivo) ou pela variável `DIE_AFTER` (testes automatizados). Também é possível rodar tudo sem Docker com `./scripts/run_local.sh`, que sobe os mesmos processos em `localhost`.

### 3.4 Diagramas de sequência

**Ricart-Agrawala — disputa entre 3 nós (timestamps concorrentes, desempate por id):**

```
node1 (ts=1,id=1)        node2 (ts=1,id=2)        node3 (ts=1,id=3)
  │── REQUEST(1,1) ──────────►│                        │
  │── REQUEST(1,1) ────────────────────────────────────►│
  │◄───────────── REQUEST(1,2) │── REQUEST(1,2) ────────►│
  │◄─────────────────────────────────────── REQUEST(1,3)│
  │  (1,1)<(1,2): ADIA        │  (1,2)<(1,3): ADIA     │  (1,3) perde p/ ambos
  │◄────── REPLY ─────────────│◄────── REPLY ──────────│
  │◄────────────────REPLY─────────────────────────────│
  ├─ ENTRA NA SC              │ aguarda node1          │ aguarda node1 e node2
  ├─ SAI → envia REPLYs adiados ──► node2 ENTRA ... → node3 ENTRA
```

**Bully — queda do coordenador e nova eleição:**

```
node5 (líder) ──HEARTBEAT──► node1..node4         (a cada 1s)
   X  crash (docker compose kill node5)
node1..4: 4s sem heartbeat ⇒ timeout
node1 ──ELECTION──► node2,3,4   node2 ──ELECTION──► node3,4   ...
node4: responde OK aos menores; ELECTION → node5 (morto, sem resposta)
node4: timeout de OK ⇒ VENCEU ──COORDINATOR──► node1,2,3
node4 ──HEARTBEAT──► node1..node3
```

## 4. Testes e experimentos

### 4.1 Testes automatizados de invariantes

`tests/run_all.py` sobe processos Python reais em `localhost` (mesma base de código do Docker; só muda host/porta) e valida os invariantes de cada algoritmo diretamente nos logs:

| Teste | Invariante verificado | Resultado |
|---|---|---|
| Lamport (3 nós × 3 msgs) | Clock Condition: L(recebimento) > ts(mensagem) em todos os 9 recebimentos | PASS |
| Ricart-Agrawala (3 nós × 2 entradas) | 6 seções críticas, zero sobreposição em tempo físico; todos entram (sem starvation) | PASS |
| Bully (5 nós, node5 morre aos 8 s) | Bootstrap elege node5; após o crash, os 4 sobreviventes convergem para node4 | PASS |

A suíte foi executada três vezes consecutivas com resultado idêntico (3× "TODOS OS TESTES PASSARAM"), além de dez execuções isoladas do Ricart-Agrawala sem qualquer violação — importante porque bugs de concorrência são intermitentes por natureza.

### 4.2 Trechos de execução real

**Lamport** — o nó lento salta o relógio ao receber do rápido (IR2), e o recebimento é sempre maior que o envio:

```
[node-3] L=19 | ENVIO msg #3 para node-1
[node-1] L=20 | RECEBI msg #3 de node-3 (ts_remoto=19, local_antes=18)
```

**Ricart-Agrawala** — três REQUESTs concorrentes com ts=1; a ordem de entrada segue (ts, id) e os REPLYs adiados destravam a fila na saída:

```
[node-1] L=01 | QUERO a SC — REQUEST(ts=1) para [2, 3]
[node-2] L=01 | QUERO a SC — REQUEST(ts=1) para [1, 3]
[node-3] L=01 | QUERO a SC — REQUEST(ts=1) para [1, 2]
[node-1] L=06 | REQUEST(ts=1) de node-3 ADIADO (meu pedido: ts=1, ...)
[node-1] >>> ENTREI na seção crítica (rodada 1) <<<
[node-1] <<< SAINDO da seção crítica (rodada 1) >>>
[node-1] L=08 | REPLY para node-3
[node-2] >>> ENTREI na seção crítica (rodada 1) <<<
```

**Bully** — crash aos 8 s, detecção por timeout aos ~12,5 s, novo líder anunciado ~2 s depois, visão final unânime:

```
17:28:10.512 [node-5] *** VENCI a eleição: sou o novo coordenador (id=5) ***
17:28:18.525 [node-5] XXX SIMULANDO CRASH deste nó (DIE_AFTER=8s) XXX
17:28:23.003 [node-1] !!! coordenador node-5 SEM heartbeat há > 4s — presumo falha !!!
17:28:23.004 [node-1] ### INICIANDO ELEIÇÃO (motivo: timeout de heartbeat do node-5) ###
17:28:25.007 [node-4] *** VENCI a eleição: sou o novo coordenador (id=4) ***
17:28:35.5xx [node-1..4] FIM | coordenador final segundo este nó: node-4
```

A latência de recuperação medida (crash → novo coordenador anunciado) foi de ≈ 6,5 s, decomposta em ≈ 4,5 s de detecção (FAILURE_TIMEOUT + fase do monitor) e ≈ 2 s de eleição (ELECTION_TIMEOUT esperando OK do morto). É o trade-off central de detecção por timeout: valores menores recuperam mais rápido, mas aumentam o risco de eleição espúria em rede lenta.

No bootstrap do Bully, os cinco nós convocam eleição quase simultaneamente e o node5 chega a anunciar a vitória mais de uma vez — uma por eleição que os menores lhe encaminham. Mantivemos o comportamento de propósito: é a demonstração empírica da questão 24 da Lista 6 (eleições simultâneas convergem; anúncios repetidos são idempotentes, custam apenas mensagens extras).

### 4.3 Um bug que valeu o aprendizado

Durante os testes, o verificador de sobreposição acusou violação de exclusão mútua. A investigação (dez execuções instrumentadas) mostrou que o algoritmo estava correto: o defeito estava no *teste*, em dois pontos — (i) a expressão regular `(ENTREI|SAINDO) na? seção` nunca casava as linhas "SAINDO **da** seção", apagando as saídas e fazendo duas entradas consecutivas parecerem sobrepostas; (ii) quando `SAINDO` de um nó e `ENTREI` do próximo caem no mesmo milissegundo (legítimo: o REPLY sai logo após o log de saída e o localhost entrega em < 1 ms), a ordenação alfabética invertia os eventos. A lição, que levamos para o relatório de propósito: em sistemas distribuídos, o instrumento de observação também é código concorrente e precisa ser validado como tal.

## 5. Comentários sobre a experiência

O que mais exigiu cuidado não foram os algoritmos em si — as regras cabem em meia página cada — e sim o entorno: framing de mensagens sobre TCP, atomicidade do relógio entre threads, a fila de deferidos do Ricart-Agrawala (esquecer de esvaziá-la na saída da SC trava o sistema inteiro) e a calibração dos timeouts do Bully. Implementar os três sobre a mesma camada `common/` deixou visível a conexão conceitual entre eles: o Ricart-Agrawala consome a ordem total (ts, id) que o Lamport fornece, e o Bully cobre justamente a falha que o Ricart-Agrawala não tolera.

## 6. Fontes utilizadas

**Código:** todo o código deste repositório foi escrito pelos autores especificamente para este trabalho. Nenhum trecho foi copiado de repositórios ou tutoriais; as fontes abaixo fundamentaram o projeto (pseudocódigo dos papers e do livro-texto, documentação oficial das ferramentas).

1. L. Lamport. *Time, Clocks, and the Ordering of Events in a Distributed System.* Communications of the ACM, 21(7):558–565, 1978.
2. G. Ricart, A. K. Agrawala. *An Optimal Algorithm for Mutual Exclusion in Computer Networks.* Communications of the ACM, 24(1):9–17, 1981.
3. H. Garcia-Molina. *Elections in a Distributed Computing System.* IEEE Transactions on Computers, C-31(1):48–59, 1982.
4. M. van Steen, A. S. Tanenbaum. *Distributed Systems*, 4ª ed., 2023. Capítulo 5 (Coordination). distributed-systems.net.
5. Material da disciplina MC714 1s2026: Lista de Exercícios 5 (Q8), Lista 6 (Q7, Q15, Q19–Q26) e Lista 8 (Q1–Q5, contexto de tolerância a falhas).
6. Documentação oficial do Python 3.12: módulos `socket`, `socketserver`, `threading`, `json`, `logging`. docs.python.org.
7. Documentação oficial do Docker Compose: redes, resolução de nomes de serviço e ciclo de vida de contêineres. docs.docker.com.
