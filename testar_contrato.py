"""Aula 3 - Tres eventos de exemplo contra o contrato: um valido e dois invalidos."""
import json

from contratos import ContratoInvalido, validar

BASE = {
    "event_id": "6f1c2b0e-3a4d-4c5e-9f10-2b7a8c9d0e11",
    "event_type": "PedidoCriado",
    "event_version": 1,
    "order_id": "ped-8f21a0c3",
    "occurred_at": "2026-11-28T08:41:07Z",
    "producer": "app-cliente",
    "payload": {
        "cliente_id": "cli-77",
        "restaurante_id": 3,
        "itens": [{"sku": "pizza-marg", "qtd": 1, "preco_unitario": 54.9}],
        "valor_total": 54.9,
    },
}


def variante(descricao, alteracao):
    evento = json.loads(json.dumps(BASE))
    alteracao(evento)
    return descricao, evento


CASOS = [
    ("valido", BASE),
    variante("sem cliente_id", lambda e: e["payload"].pop("cliente_id")),
    variante("versao desconhecida (v9)", lambda e: e.update(event_version=9)),
]

for descricao, evento in CASOS:
    try:
        validar(evento)
        print(f"[VALIDO]   {descricao}")
    except ContratoInvalido as erro:
        print(f"[INVALIDO] {descricao}: {erro}")
