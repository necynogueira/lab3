# Desafio: evento PedidoCancelado

Nota de entrega para o desafio opcional do Lab 3 (ver seção "Desafio" do
[README-aluno.md](README-aluno.md)): adicionar um sexto tipo de evento,
`PedidoCancelado`, ao contrato e ao consumer.

## O que foi implementado

- **`contratos/pedido_cancelado.v1.json`** — contrato do payload (Draft 2020-12),
  exigindo `motivo` e `cancelado_por`, ambos string com `minLength: 1`. Segue o
  mesmo padrão dos outros payloads (ex. `pedido_pronto.v1.json`): sem campos
  extras, validado pelo cabeçalho comum (`cabecalho.v1.json`) + este arquivo.
- **`repositorio.py`** — adicionada a entrada `"PedidoCancelado": "CANCELADO"`
  no dicionário `STATUS`. Não precisou de nenhuma lógica nova: o evento
  reaproveita a mesma idempotência (`eventos_processados`) e a regra "última
  versão vence" (`UPDATE ... WHERE atualizado_em <= %s`) que já existiam para
  os outros cinco eventos.
- **`cancelar.py`** — script de linha de comando que monta e publica um
  evento `PedidoCancelado` para um `order_id` existente, pedindo
  interativamente `order_id`, `motivo` e `cancelado_por`.

## Como testar

```bash
python cancelar.py
# order_id do pedido a cancelar: ped-XXXXXXXX   (um order_id que já exista em `pedidos`)
# motivo do cancelamento: desistencia
# cancelado por (cliente/restaurante/sistema): cliente

python consumer.py --grupo g-cancel --sair-ocioso 8
```

**Você deve ver:** o consumer imprime uma linha `[OK] ... PedidoCancelado` para
o pedido. Conferindo no banco:

```bash
docker exec -i postgres psql -U delivery -d delivery -c "SELECT order_id, status FROM pedidos WHERE order_id='ped-XXXXXXXX'"
```

o `status` aparece como `CANCELADO`.

## Casos cobertos pela mesma validação existente

- `PedidoCancelado` com `motivo` ou `cancelado_por` ausente é barrado pelo
  contrato (producer e consumer), igual aos outros tipos de evento.
- `PedidoCancelado` para um `order_id` que não existe em `pedidos` levanta
  `ErroDeNegocio` e vai para a DLQ, pela mesma regra já usada pelos demais
  eventos quando o pedido é desconhecido.

## Status

Testado manualmente de ponta a ponta (evento publicado via `cancelar.py`,
consumido por `consumer.py`, status do pedido confirmado como `CANCELADO` no
PostgreSQL).
