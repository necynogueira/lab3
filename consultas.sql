-- Estado atual dos pedidos
SELECT status, count(*) FROM pedidos GROUP BY status ORDER BY 2 DESC;

-- Quantos eventos foram aplicados (deve ser igual ao numero de eventos UNICOS publicados)
SELECT count(*) AS eventos_aplicados FROM eventos_processados;

-- Historia de um pedido (troque o order_id)
SELECT event_type, occurred_at FROM eventos_processados
WHERE order_id = 'ped-xxxxxxxx' ORDER BY occurred_at;

-- Pedidos que nao chegaram ao fim do ciclo
SELECT order_id, status, atualizado_em FROM pedidos WHERE status <> 'ENTREGUE';
