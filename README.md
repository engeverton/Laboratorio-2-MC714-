# MC714 - Trabalho 2: Algoritmos Distribuidos

Implementacao, do zero e em Python puro (somente stdlib), de tres algoritmos
classicos de sistemas distribuidos, com troca de mensagens **real** via
sockets TCP entre processos isolados em conteineres Docker:

| Algoritmo | Problema | Referencia primaria |
|---|---|---|
| Relogio logico de Lamport | Ordenacao de eventos sem relogio global | Lamport (1978) |
| Ricart-Agrawala | Exclusao mutua distribuida | Ricart & Agrawala (1981) |
| Bully (valentao) | Eleicao de lider apos falha | Garcia-Molina (1982) |

**Autores:** Maria Eduarda Xavier Messias (183611) e Everton Mendes de Almeida (260426)

## Requisitos

- Docker + Docker Compose (v2) - **ou** apenas Python >= 3.10 para execucao local.
- Nenhuma dependencia externa: o codigo usa somente `socket`, `socketserver`,
  `threading`, `json`, `logging`, `os`, `time` da biblioteca padrao.
- Nao ha build de imagem: os Compose files usam `python:3.12-slim` oficial
  com o codigo montado por volume.

## Como executar (Docker Compose)

```bash
# 1) Relogio de Lamport (3 nos)
docker compose -f docker-compose.lamport.yml up
docker compose -f docker-compose.lamport.yml down

# 2) Exclusao mutua Ricart-Agrawala (3 nos disputando a secao critica)
docker compose -f docker-compose.ricart.yml up
docker compose -f docker-compose.ricart.yml down

# 3) Eleicao Bully (5 nos) - demonstracao interativa de falha:
docker compose -f docker-compose.bully.yml up
# em outro terminal, derrube o coordenador (node5):
docker compose -f docker-compose.bully.yml kill node5
# observe a eleicao; node4 vence. Opcional: ressuscitar o antigo lider:
docker compose -f docker-compose.bully.yml start node5
docker compose -f docker-compose.bully.yml down
```

## Como executar (local, sem Docker)

```bash
./scripts/run_local.sh lamport   # 3 nos
./scripts/run_local.sh ricart    # 3 nos
./scripts/run_local.sh bully     # 5 nos; o maior morre sozinho aos 8s
```

## Testes automatizados

```bash
python3 tests/run_all.py
```

Sobe processos reais em `localhost` e valida tres invariantes nos logs:

1. **Lamport** - Clock Condition: todo recebimento tem relogio maior que o
   timestamp da mensagem recebida.
2. **Ricart-Agrawala** - exclusao mutua: nenhum par de secoes criticas se
   sobrepoe em tempo fisico; todos os nos entram o no. esperado de vezes.
3. **Bully** - apos o crash do coordenador, todos os sobreviventes convergem
   para o mesmo novo lider (o maior id vivo).

## Estrutura do repositorio

```
src/
  common/               codigo compartilhado pelos 3 algoritmos
    clock.py            relogio de Lamport thread-safe (regras IR1/IR2)
    messaging.py        transporte TCP: framing JSON-por-linha, servidor
                        thread-por-conexao, envio com retry, registro de peers
    log_config.py       logging estruturado (hora fisica + relogio logico)
  lamport/node.py       demo do relogio logico (eventos internos + mensagens)
  ricart_agrawala/node.py  protocolo REQUEST/REPLY com fila de adiados
  bully/node.py         eleicao + heartbeat do coordenador + deteccao de falha
tests/run_all.py        testes de integracao (invariantes sobre logs)
scripts/run_local.sh    execucao local sem Docker
docker-compose.*.yml    um arquivo por algoritmo, sem build step
```

## Decisoes de projeto (resumo)

- **Framing JSON por linha**: TCP e fluxo de bytes; o `\n` delimita mensagens
  e `socket.makefile()` fornece `readline()` bufferizado.
- **Conexao por mensagem**: elimina gerenciamento de conexoes persistentes;
  custo de handshake irrelevante nesta escala.
- **Retry com backoff no envio**: conteineres sobem fora de ordem; a aplicacao
  tolera em vez de depender de `depends_on`.
- **Estado sob `threading.Condition`**: as threads do servidor TCP e a thread
  principal compartilham o estado do protocolo; `wait/notify` implementa o
  bloqueio "esperar todos os REPLYs" do Ricart-Agrawala.
- **Deteccao de falha por heartbeat + timeout** no Bully: unica forma pratica
  em sistema assincrono; timeouts documentados como constantes no topo do
  modulo.

## Fontes

- L. Lamport. *Time, Clocks, and the Ordering of Events in a Distributed
  System.* Communications of the ACM, 21(7), 1978.
- G. Ricart, A. Agrawala. *An Optimal Algorithm for Mutual Exclusion in
  Computer Networks.* Communications of the ACM, 24(1), 1981.
- H. Garcia-Molina. *Elections in a Distributed Computing System.* IEEE
  Transactions on Computers, C-31(1), 1982.
- M. van Steen, A. S. Tanenbaum. *Distributed Systems*, 4a ed., 2023 -
  capitulo 5 (Coordination). Disponivel em distributed-systems.net.
- Documentacao oficial do Python: `socket`, `socketserver`, `threading`,
  `json`, `logging`.
- Documentacao oficial do Docker Compose (networking e nomes de servico).

Todo o codigo foi escrito pelos autores para este trabalho; nenhum trecho
foi copiado de repositorios de terceiros. O relatorio detalha as decisoes
e o documento de estudo explica o codigo linha a linha.
