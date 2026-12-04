"""Desafio - Publica um evento PedidoCancelado para um pedido existente."""
from producer import montar_evento, publicar, producer

order_id = input("order_id do pedido a cancelar: ").strip()
motivo = input("motivo do cancelamento: ").strip()
cancelado_por = input("cancelado por (cliente/restaurante/sistema): ").strip()

evento = montar_evento(
    "PedidoCancelado", 1, order_id, "app-cliente",
    {"motivo": motivo, "cancelado_por": cancelado_por},
)
publicar(evento)
producer.flush()
print(f"Evento PedidoCancelado publicado para {order_id}")