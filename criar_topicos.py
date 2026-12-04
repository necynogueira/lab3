"""Aula 3 - Cria os topicos versionados do contrato.

Convencao de nome: <dominio>.<entidade>.<versao-do-contrato>
  delivery.pedidos.v1       eventos do ciclo de vida do pedido (3 particoes)
  delivery.pedidos.v1.dlq   eventos que violam o contrato ou nao puderam ser aplicados

Uso: python criar_topicos.py [--recriar]
"""
import sys
import time

from confluent_kafka.admin import AdminClient, NewTopic

TOPICOS = ["delivery.pedidos.v1", "delivery.pedidos.v1.dlq"]
admin = AdminClient({"bootstrap.servers": "localhost:9092"})


def aguardar(resultado, acao):
    for topico, futuro in resultado.items():
        try:
            futuro.result()
            print(f"{acao}: {topico}")
        except Exception as erro:
            print(f"{topico}: {erro}")


if "--recriar" in sys.argv:
    aguardar(admin.delete_topics(TOPICOS), "apagado")
    time.sleep(5)
aguardar(admin.create_topics([NewTopic(t, num_partitions=3, replication_factor=1) for t in TOPICOS]), "criado")
