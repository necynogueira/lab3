# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Visão geral

Laboratório didático (Aula 3) sobre contratos de eventos versionados e consumo idempotente. Um
producer publica eventos do ciclo de vida de um pedido de delivery no Kafka; um consumer lê esses
eventos, valida contra um contrato (JSON Schema) e aplica o efeito no PostgreSQL de forma
idempotente, roteando eventos inválidos para uma DLQ. Não é um repositório git.

## Ambiente e comandos

Infra via Docker: Kafka (porta 9092), Kafka UI (http://localhost:8080), PostgreSQL (porta 5435 no
host, mapeada para 5432 no contêiner; usuário/senha/db `delivery`). As tabelas em `init.sql` só são
criadas na primeira subida do volume.

```bash
docker compose up -d                 # sobe Kafka, Kafka UI e PostgreSQL
docker compose down -v                # derruba tudo e limpa o volume (reseta o banco)
pip install confluent-kafka jsonschema psycopg2-binary   # dependências Python

python criar_topicos.py               # cria delivery.pedidos.v1 e delivery.pedidos.v1.dlq (3 partições)
python criar_topicos.py --recriar     # apaga e recria os tópicos do zero

python verificar_ambiente.py          # teste de fumaça fim-a-fim; TRUNCA pedidos/eventos_processados
python testar_contrato.py             # 1 evento válido + 2 inválidos contra o contrato

python producer.py --pedidos 10
python producer.py --pedidos 10 --invalido-a-cada 7       # fabrica eventos inválidos (barrados na origem)
python producer.py --pedidos 10 --invalido-a-cada 7 --sem-validar   # publica mesmo os inválidos (para testar a DLQ)
python producer.py --pedidos 10 --versao-criado 2         # PedidoCriado na v2 (com campo canal)
python producer.py --duplicar-a-cada 5                     # reenvia o mesmo event_id (duplicata proposital)

python consumer.py                                # lê o tópico, roda até Ctrl+C (mostra resumo ao sair)
python consumer.py --grupo <nome>                  # consumer group isolado (necessário ao reiniciar um cenário)
python consumer.py --sair-ocioso 8                 # encerra sozinho após N s sem mensagens (útil em testes/scripts)
python consumer.py --crash-apos 8                  # derruba o processo após gravar no banco e antes do commit Kafka

python compatibilidade.py contratos/pedido_criado.v1.json contratos/pedido_criado.v2.json
```

Resetar um cenário do zero (necessário antes de rodar o passo 6/7 do guia, senão eventos antigos
contam como duplicados): `python criar_topicos.py --recriar` seguido de truncar as tabelas, ex.
`docker exec -i postgres psql -U delivery -d delivery -c "TRUNCATE pedidos, eventos_processados"`
(no PowerShell, consultas via arquivo usam `Get-Content consultas.sql | docker exec -i postgres psql -U delivery -d delivery`).

Não há um único "test runner": `verificar_ambiente.py` é o smoke test fim-a-fim que orquestra os
outros scripts como subprocessos e confere contagens no banco e na DLQ.

## Arquitetura

```
contratos/ (fonte única do contrato)
      /                    \
     v                      v
producer.py --valida--> Kafka --> consumer.py --valida--> PostgreSQL (pedidos, eventos_processados)
                    (delivery.pedidos.v1,                      |
                     3 partições)                        +--(inválido/inaplicável)--> DLQ: delivery.pedidos.v1.dlq
```

- **Contrato como artefato** (`contratos.py`, pasta `contratos/`): cada evento tem um cabeçalho
  comum (`contratos/cabecalho.v1.json`) e um payload por tipo+versão
  (`contratos/<snake_case(event_type)>.v<event_version>.json`, ex. `pedido_criado.v1.json`).
  `validar(evento)` carrega os dois JSON Schemas (Draft 2020-12, cacheados via `lru_cache`) e
  levanta `ContratoInvalido` com a lista de campos que violaram a regra. O nome do arquivo de
  payload é resolvido dinamicamente a partir de `event_type`/`event_version`, então um novo tipo
  de evento só precisa de um novo arquivo JSON em `contratos/`, sem mudar `contratos.py`.
- **Validação nos dois lados**: o producer valida antes de publicar (erro morre na origem, nunca
  chega ao Kafka) e o consumer valida de novo antes de aplicar (protege o banco de mensagens que
  driblaram o producer, ex. via `--sem-validar`).
- **Versionamento de contrato**: o nome do tópico leva a versão (`dominio.entidade.vN`); uma
  mudança incompatível vira `v2`. `compatibilidade.py` compara dois JSON Schemas e falha
  (`INCOMPATIVEL`, exit 1) se um campo foi removido, um tipo mudou, um valor de enum foi removido
  ou um novo campo obrigatório foi adicionado — essa última regra é o que permite v1 e v2
  conviverem no mesmo tópico (campo novo precisa ser opcional).
- **Idempotência no consumer** (`repositorio.py`): dentro da mesma transação do banco, insere
  `event_id` em `eventos_processados` (PRIMARY KEY) com `ON CONFLICT DO NOTHING`; se `rowcount == 0`
  o evento já foi processado e nenhum efeito é reaplicado. Só então o efeito de negócio é aplicado
  em `pedidos` (mapa `STATUS` por `event_type`). Updates de status usam
  `WHERE atualizado_em <= %s` para que um evento atrasado não sobrescreva um estado mais novo.
  `ErroDeNegocio` é levantado quando o evento é válido pelo contrato mas inaplicável (ex.
  `PedidoCriado` para um pedido já conhecido, ou evento para `order_id` desconhecido).
- **Ordem banco-depois-commit**: o consumer só faz `consumer.commit()` no Kafka depois que a
  transação no PostgreSQL teve sucesso (`with conn:` em volta de `repositorio.aplicar`). Isso
  garante at-least-once: uma queda entre o commit no banco e o commit no Kafka (simulada com
  `--crash-apos`) faz o evento ser relido, mas a idempotência do passo anterior absorve o reprocessamento.
  Essa combinação é o que impede o efeito duplo sem exigir exactly-once no Kafka.
- **DLQ**: `json.JSONDecodeError`, `ContratoInvalido` e `ErroDeNegocio` são capturados no laço
  principal do consumer e o evento é republicado em `delivery.pedidos.v1.dlq` com headers `erro`
  (motivo) e `origem` (tópico/partição/offset originais); o offset da mensagem original ainda é
  commitado, então a partição não trava. Um `PedidoCriado` inválido faz os eventos seguintes do
  mesmo pedido caírem na DLQ também (pedido nunca chega a existir em `pedidos`).
- Scripts são utilitários de linha de comando independentes (sem pacote/módulo compartilhado além
  de `contratos.py` e `repositorio.py`, que são importados pelos demais); não há camada de API ou
  framework web.
