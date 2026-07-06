"""
Logging estruturado e uniforme para os tres algoritmos.

Formato escolhido:
    HH:MM:SS.mmm [node-3] L=07 | REQUEST enviado a todos

- Hora fisica com milissegundos: permite verificar, nos experimentos, que
  duas secoes criticas NAO se sobrepuseram no tempo real (invariante do
  Ricart-Agrawala) e medir latencia de eleicao no Bully.
- [node-N]: identifica o processo quando os logs dos conteineres aparecem
  intercalados no `docker compose up`.
- L=xx: valor do relogio de Lamport no momento do log (quando aplicavel),
  para conferir a Clock Condition a olho nu.

`python -u` no docker-compose desliga o buffer de stdout - sem isso os
logs so apareceriam em blocos, atrapalhando a demonstracao ao vivo.
"""

import logging
import sys


def setup_logging(node_id: int) -> logging.Logger:
    fmt = f"%(asctime)s.%(msecs)03d [node-{node_id}] %(message)s"
    logging.basicConfig(
        level=logging.INFO,
        format=fmt,
        datefmt="%H:%M:%S",
        stream=sys.stdout,
        force=True,  # sobrescreve config previa (importante nos testes locais)
    )
    return logging.getLogger(f"node{node_id}")
