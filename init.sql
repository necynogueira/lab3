-- Executado automaticamente na primeira subida do PostgreSQL.
-- pedidos: estado atual (o "ultimo capitulo"). eventos_processados: memoria de idempotencia.
CREATE TABLE IF NOT EXISTS pedidos (
    order_id       text PRIMARY KEY,
    status         text NOT NULL,
    restaurante_id integer,
    valor_total    numeric(10, 2),
    atualizado_em  timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS eventos_processados (
    event_id      uuid PRIMARY KEY,          -- a PK e o que impede o efeito duplo
    order_id      text NOT NULL,
    event_type    text NOT NULL,
    occurred_at   timestamptz NOT NULL,
    processado_em timestamptz NOT NULL DEFAULT now()
);
