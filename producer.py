"""Aula 3 - Producer que respeita o contrato.

Publica no topico versionado delivery.pedidos.v1, com chave order_id e acks=all.
Antes de publicar, VALIDA o evento contra o contrato: o erro e barrado na origem.

Uso:
  python producer.py --pedidos 10
  python producer.py --pedidos 10 --versao-criado 2       PedidoCriado v2 (com canal)
  python producer.py --pedidos 10 --invalido-a-cada 7     fabrica eventos invalidos
  python producer.py --pedidos 10 --invalido-a-cada 7 --sem-validar
        publica mesmo os invalidos, para ver o consumer rejeitar para a DLQ
  python producer.py --duplicar-a-cada 5                  reenvia o mesmo evento (mesmo event_id)
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

from contratos import ContratoInvalido, validar

TOPIC = "delivery.pedidos.v1"

parser = argparse.ArgumentParser()
parser.add_argument("--pedidos", type=int, default=10)
parser.add_argument("--intervalo", type=float, default=0.1)
parser.add_argument("--versao-criado", type=int, choices=[1, 2], default=1)
parser.add_argument("--invalido-a-cada", type=int, default=0)
parser.add_argument("--sem-validar", action="store_true")
parser.add_argument("--duplicar-a-cada", type=int, default=0)
args = parser.parse_args()

producer = Producer({"bootstrap.servers": "localhost:9092", "acks": "all", "enable.idempotence": True})


def agora() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def montar_evento(tipo: str, versao: int, order_id: str, origem: str, payload: dict) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": tipo,
        "event_version": versao,
        "order_id": order_id,
        "occurred_at": agora(),
        "producer": origem,
        "payload": payload,
    }


def ciclo_do_pedido(order_id: str):
    """Gera os seis eventos do pedido, com o contrato do projeto integrador."""
    restaurante = random.randint(1, 5)
    itens = [{"sku": f"prato-{random.randint(1, 9)}", "qtd": random.randint(1, 3),
              "preco_unitario": round(random.uniform(15, 60), 2)} for _ in range(random.randint(1, 3))]
    total = round(sum(i["qtd"] * i["preco_unitario"] for i in itens), 2)
    entregador = f"ent-{random.randint(1, 20)}"
    criado = {"cliente_id": f"cli-{random.randint(1, 500)}", "restaurante_id": restaurante,
              "itens": itens, "valor_total": total}
    if args.versao_criado == 2:
        criado["canal"] = random.choice(["app", "site", "telefone"])

    yield montar_evento("PedidoCriado", args.versao_criado, order_id, "app-cliente", criado)
    yield montar_evento("PagamentoAprovado", 1, order_id, "pagamentos",
                   {"pagamento_id": f"pg-{uuid.uuid4().hex[:8]}",
                    "metodo": random.choice(["cartao", "pix", "vale"]), "valor": total})
    yield montar_evento("PedidoEmPreparacao", 1, order_id, "restaurante",
                   {"restaurante_id": restaurante, "tempo_estimado_min": random.randint(10, 40)})
    yield montar_evento("PedidoPronto", 1, order_id, "restaurante", {"restaurante_id": restaurante})
    previsao = (datetime.now(timezone.utc) + timedelta(minutes=25)).isoformat().replace("+00:00", "Z")
    yield montar_evento("SaiuParaEntrega", 1, order_id, "logistica",
                   {"entregador_id": entregador, "previsao_entrega": previsao})
    yield montar_evento("PedidoEntregue", 1, order_id, "entregador",
                   {"entregador_id": entregador, "entregue_em": agora()})


def entregue(err, msg):
    if err:
        print(f"[ERRO] {err}")


def publicar(evento: dict):
    producer.produce(TOPIC, key=evento["order_id"], value=json.dumps(evento), callback=entregue)
    producer.poll(0)
    time.sleep(args.intervalo)


def main():
    n = publicados = barrados = 0
    for _ in range(args.pedidos):
        order_id = f"ped-{uuid.uuid4().hex[:8]}"
        for evento in ciclo_do_pedido(order_id):
            n += 1
            if args.invalido_a_cada and n % args.invalido_a_cada == 0:
                evento["payload"] = {}  # defeito proposital: payload sem campos obrigatorios
            if not args.sem_validar:
                try:
                    validar(evento)
                except ContratoInvalido as erro:
                    barrados += 1
                    print(f"[BARRADO NA ORIGEM] {evento['event_type']} {order_id}: {erro}")
                    continue
            publicar(evento)
            publicados += 1
            if args.duplicar_a_cada and n % args.duplicar_a_cada == 0:
                publicar(evento)  # mesma mensagem, mesmo event_id: simula retry do produtor
                print(f"[DUPLICADO] {evento['event_type']} {order_id} event_id={evento['event_id'][:8]}")
                publicados += 1
    producer.flush()
    print(f"{publicados} publicados, {barrados} barrados na origem.")


if __name__ == "__main__":
    main()
