"""Aula 3 - Consumer idempotente: Kafka -> PostgreSQL, com contrato e DLQ.

Para cada mensagem:
  1. le o JSON e valida contra o contrato;
  2. aplica o evento no PostgreSQL de forma idempotente (repositorio.aplicar);
  3. so entao faz o commit do offset no Kafka (at-least-once).
Evento fora do contrato ou inaplicavel vai para delivery.pedidos.v1.dlq com o motivo no header.

Uso:
  python consumer.py
  python consumer.py --sair-ocioso 8      encerra sozinho quando acabam as mensagens
  python consumer.py --crash-apos 8
      derruba o processo DEPOIS de gravar no banco e ANTES do commit no Kafka:
      ao reiniciar, o evento chega de novo e a idempotencia impede o efeito duplo.

Variavel de ambiente: DATABASE_URL (padrao postgresql://delivery:delivery@localhost:5435/delivery)
"""
import argparse
import json
import os
import time

import psycopg2
from confluent_kafka import Consumer, Producer

from contratos import ContratoInvalido, validar
from repositorio import ErroDeNegocio, aplicar

TOPIC = "delivery.pedidos.v1"
DLQ = "delivery.pedidos.v1.dlq"

parser = argparse.ArgumentParser()
parser.add_argument("--grupo", default="pedidos-db")
parser.add_argument("--crash-apos", type=int, default=0)
parser.add_argument("--sair-ocioso", type=float, default=0,
                    help="encerra sozinho depois de N segundos sem mensagens (util em testes)")
args = parser.parse_args()

conn = psycopg2.connect(os.getenv("DATABASE_URL", "postgresql://delivery:delivery@localhost:5435/delivery"))
consumer = Consumer(
    {
        "bootstrap.servers": "localhost:9092",
        "group.id": args.grupo,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
)
saida = Producer({"bootstrap.servers": "localhost:9092", "acks": "all"})
consumer.subscribe([TOPIC])


def para_dlq(msg, erro: Exception):
    saida.produce(DLQ, key=msg.key(), value=msg.value(),
                  headers=[("erro", str(erro)[:500]), ("origem", f"{msg.topic()}[{msg.partition()}]@{msg.offset()}")])
    saida.flush()
    print(f"  -> DLQ: {erro}")


print(f"Consumer idempotente | grupo={args.grupo} | topico={TOPIC}")
lidas = aplicados = duplicados = rejeitados = 0
inicio = ultima = time.time()
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            # --sair-ocioso: so conta a ociosidade depois da 1a mensagem (ou de 30s de espera)
            if args.sair_ocioso and (time.time() - (ultima if lidas else inicio)) > (
                    args.sair_ocioso if lidas else max(args.sair_ocioso, 30)):
                break
            continue
        ultima = time.time()
        if msg.error():
            print(f"[ERRO] {msg.error()}")
            continue
        lidas += 1
        try:
            evento = json.loads(msg.value())
            validar(evento)
            with conn:  # transacao: commit se tudo certo, rollback se falhar
                novo = aplicar(conn, evento)
            if novo:
                aplicados += 1
                print(f"[OK]        P{msg.partition()} off {msg.offset():<4} {evento['order_id']} {evento['event_type']}")
            else:
                duplicados += 1
                print(f"[DUPLICADO] P{msg.partition()} off {msg.offset():<4} {evento['order_id']} "
                      f"{evento['event_type']} (ignorado, event_id ja processado)")
        except (json.JSONDecodeError, ContratoInvalido, ErroDeNegocio) as erro:
            rejeitados += 1
            para_dlq(msg, erro)

        if args.crash_apos and lidas == args.crash_apos:
            print("*** QUEDA SIMULADA: banco gravado, commit do Kafka NAO feito ***")
            os._exit(1)
        consumer.commit(msg, asynchronous=False)
except KeyboardInterrupt:
    pass
finally:
    print(f"\nlidas={lidas} aplicadas={aplicados} duplicadas={duplicados} rejeitadas={rejeitados}")
    consumer.close()
    conn.close()
