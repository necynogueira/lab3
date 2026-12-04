"""Aula 3 - Aplica eventos ao PostgreSQL de forma IDEMPOTENTE.

Ideia central: a tabela eventos_processados e a memoria do consumer.
Dentro da MESMA transacao do banco:
  1. tenta registrar o event_id (PRIMARY KEY);
  2. se ja existia, o evento e duplicado: nao faz mais nada;
  3. se e novo, aplica o efeito em pedidos.
Se qualquer passo falhar, tudo sofre rollback e o evento pode ser tentado de novo.
"""

STATUS = {
    "PedidoCriado": "CRIADO",
    "PagamentoAprovado": "PAGO",
    "PedidoEmPreparacao": "EM_PREPARACAO",
    "PedidoPronto": "PRONTO",
    "SaiuParaEntrega": "EM_ENTREGA",
    "PedidoEntregue": "ENTREGUE",
    "PedidoCancelado": "CANCELADO",

}


class ErroDeNegocio(Exception):
    """O evento e valido pelo contrato, mas nao pode ser aplicado (ex.: pedido desconhecido)."""


def aplicar(conn, evento: dict) -> bool:
    """Retorna True se aplicou o evento, False se ele era duplicado."""
    tipo, order_id, quando = evento["event_type"], evento["order_id"], evento["occurred_at"]
    cur = conn.cursor()

    cur.execute(
        "INSERT INTO eventos_processados (event_id, order_id, event_type, occurred_at) "
        "VALUES (%s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING",
        (evento["event_id"], order_id, tipo, quando),
    )
    if cur.rowcount == 0:
        return False  # duplicado: efeito ja aplicado antes

    if tipo not in STATUS:
        raise ErroDeNegocio(f"sem regra de negocio para {tipo}")

    if tipo == "PedidoCriado":
        p = evento["payload"]
        cur.execute(
            "INSERT INTO pedidos (order_id, status, restaurante_id, valor_total, atualizado_em) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (order_id) DO NOTHING",
            (order_id, STATUS[tipo], p["restaurante_id"], p["valor_total"], quando),
        )
        return True

    cur.execute("SELECT 1 FROM pedidos WHERE order_id = %s", (order_id,))
    if cur.fetchone() is None:
        raise ErroDeNegocio(f"{tipo} para pedido desconhecido {order_id}")

    # Ultima versao vence: um evento atrasado, mais antigo que o estado, nao o sobrescreve.
    cur.execute(
        "UPDATE pedidos SET status = %s, atualizado_em = %s "
        "WHERE order_id = %s AND atualizado_em <= %s",
        (STATUS[tipo], quando, order_id, quando),
    )
    return True
