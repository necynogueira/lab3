# Lab 3: contratos de eventos e consumer idempotente (guia do aluno)

Hoje o evento deixa de ser "um JSON que cada um monta do seu jeito" e vira **um contrato**: escrito num arquivo, com versão, validado por código. Depois você vai consumir esses eventos **sem efeito duplo** e gravar o estado do pedido no PostgreSQL.

Em cada passo há três coisas:

- **Rode:** o comando.
- **Você deve ver:** o resultado esperado. Se for diferente, pare e chame o professor.
- **O que isso significa:** a ligação com o que vimos nos slides.


---

## 1. O cenário

Os seis eventos do pedido continuam os mesmos:

```
PedidoCriado -> PagamentoAprovado -> PedidoEmPreparacao -> PedidoPronto -> SaiuParaEntrega -> PedidoEntregue
```

Mas agora cada evento tem **cabeçalho** (igual em todos) e **conteúdo** (`payload`, muda por tipo):

```json
{
  "event_id": "6f1c2b0e-...",          <- cabeçalho
  "event_type": "PedidoCriado",
  "event_version": 1,
  "order_id": "ped-8f21a0c3",
  "occurred_at": "2026-11-28T08:41:07Z",
  "producer": "app-cliente",
  "payload": { "cliente_id": "cli-77", ... }   <- conteúdo
}
```

Como o formato mudou em relação às Aulas 1 e 2, usamos um **tópico novo**: `delivery.pedidos.v1`.

```
                  contratos/ (a fonte única)
                   /                  \
                  v                    v
producer.py --> valida --> Kafka --> consumer.py --> valida --> PostgreSQL
 (publica)    (origem)  (3 partições)  (lê)         (destino)   pedidos
                                          |                     eventos_processados
                                          +--(inválido)--> DLQ: delivery.pedidos.v1.dlq
```

O contrato é lido pelos **dois lados**: o producer barra o erro na origem e o consumer protege o banco.

---

## 2. Antes de começar

**Você precisa de:** Docker Desktop (aberto e rodando), Python 3.10 ou mais novo e este lab descompactado.

```bash
pip install confluent-kafka jsonschema psycopg2-binary
```

**Abra dois terminais**, os dois dentro da pasta deste laboratório:

| Terminal | Para quê |
| --- | --- |
| T1 | consumer |
| T2 | producer e comandos soltos |

Abra também o navegador em **http://localhost:8080** (Kafka UI).

> **Windows (PowerShell) × Linux/macOS:** só muda o jeito de rodar o arquivo de consultas no banco.
>
> | Ação | Linux/macOS | Windows PowerShell |
> | --- | --- | --- |
> | Rodar consultas.sql | `docker exec -i postgres psql -U delivery -d delivery < consultas.sql` | `Get-Content consultas.sql \| docker exec -i postgres psql -U delivery -d delivery` |

**Regra importante:** o consumer não termina sozinho, ele espera novas mensagens. Quando parar de aparecer texto, aperte **Ctrl+C** (ele mostra um resumo ao sair). Se preferir, rode com `--sair-ocioso 8`, que encerra sozinho depois de 8 segundos sem mensagens.

---

## 3. Passo a passo

### Passo 1: ambiente (10 min)

**Rode:**

```bash
docker compose up -d
python criar_topicos.py
```

**Você deve ver:** `criado: delivery.pedidos.v1` e `criado: delivery.pedidos.v1.dlq`. Na Kafka UI, os dois tópicos aparecem com 3 partições.

**O que isso significa:** o nome do tópico leva a versão do contrato (`dominio.entidade.vN`). Uma mudança incompatível vira `v2`, com outro tópico.

> O Postgres deste lab já é publicado na porta **5435** do host (não 5432), justamente para não conflitar com um PostgreSQL local comum. Se mesmo assim a porta 5435 estiver ocupada, remapeie o `docker-compose.yml` para outra porta do host (ex. `5436:5432`) e aponte `DATABASE_URL` para ela (`consumer.py` e `verificar_ambiente.py` já usam essa variável). Os comandos `docker exec -i postgres psql ...` deste guia continuam funcionando sem alteração, pois rodam dentro da rede do contêiner.

---

### Passo 2: o contrato como arquivo (15 min)

**Faça:** abra a pasta `contratos/` e leia `cabecalho.v1.json` e `pedido_criado.v1.json`. Procure: quais campos são **obrigatórios**? Que **regras** de valor existem (mínimo, maior que zero)?

**Rode:**

```bash
python testar_contrato.py
```

**Você deve ver:**

```
[VALIDO]   valido
[INVALIDO] sem cliente_id: payload.(raiz): 'cliente_id' is a required property
[INVALIDO] versao desconhecida (v9): contrato desconhecido: PedidoCriado v9
```

**O que isso significa:** o contrato deixou de ser comentário: é um arquivo que o código lê. A mensagem de erro diz **qual campo** quebrou a regra, e isso é o que você vai ler na DLQ no passo 7.

---

### Passo 3: evoluir sem quebrar ninguém (15 min)

**Rode:**

```bash
python compatibilidade.py contratos/pedido_criado.v1.json contratos/pedido_criado.v2.json
python compatibilidade.py contratos/pedido_criado.v1.json contratos/exemplos/pedido_criado.v3_quebrado.json
```

**Você deve ver:** o primeiro termina com `COMPATIVEL`. O segundo termina com `INCOMPATIVEL` e uma lista: campos removidos (`cliente_id`, `valor_total`) e novos campos obrigatórios (`mesa`, `total`).

**O que isso significa:** a v2 só **adiciona um campo opcional** (`canal`), então quem lê a v1 continua funcionando. A v3 renomeia e remove campos, o que quebra consumidores. É o quadro "Evoluir sem quebrar ninguém" do slide 16, aplicado por um programa. Na vida real essa verificação roda no CI, antes do deploy.

**Pense:** abra a v3 e diga qual mudança de contrato do slide 16 ela representa em cada linha.

---

### Passo 4: producer que valida antes de publicar (15 min)

**Rode:**

```bash
python producer.py --pedidos 10
python producer.py --pedidos 10 --invalido-a-cada 7
python producer.py --pedidos 10 --versao-criado 2
```

**Você deve ver:**

- 1º comando: `60 publicados, 0 barrados na origem.`
- 2º comando: linhas `[BARRADO NA ORIGEM] ...` com o campo que faltou, e no fim `52 publicados, 8 barrados na origem.`
- 3º comando: `60 publicados`. Agora o `PedidoCriado` tem a versão 2, com o campo `canal`.

**O que isso significa:** o evento ruim **não chegou ao Kafka**: o erro morreu na origem (slide 14). O 3º comando mostra **v1 e v2 convivendo** no mesmo tópico. É por isso que o consumer precisa ser tolerante com campos que não conhece (slide 15).

---

### Passo 5: consumer idempotente, do Kafka para o PostgreSQL (25 min)

**Rode no T1:**

```bash
python consumer.py
```

**Você deve ver:** linhas `[OK] P1 off 0 ped-... PedidoCriado`. Ele lê tudo o que os passos anteriores publicaram. Quando parar, Ctrl+C. O resumo mostra `aplicadas` igual ao total publicado e `duplicadas=0`.

**Rode no T2 (consultas no banco):**

```bash
docker exec -i postgres psql -U delivery -d delivery < consultas.sql
```

(No PowerShell, use o comando da tabela da seção 2.)

**Você deve ver:** pedidos agrupados por status (a maioria `ENTREGUE`) e o total de `eventos_aplicados`.

**O que isso significa:** para cada evento, o consumer (1) valida o contrato, (2) grava no banco **numa transação** e (3) só então faz o commit no Kafka. É a ordem "banco primeiro, commit depois" da Aula 2, agora com um detector de duplicata: a chave primária `event_id` da tabela `eventos_processados`.

**Leia o código:** abra `repositorio.py` e ache o `INSERT ... ON CONFLICT DO NOTHING`. Quando ele insere 0 linhas, o evento já foi processado e nada mais acontece.

---

### Passo 6: duplicata proposital (15 min)

Comece do zero, senão os eventos dos passos anteriores aparecem como duplicados.

**Rode:**

```bash
python criar_topicos.py --recriar
docker exec -i postgres psql -U delivery -d delivery -c "TRUNCATE pedidos, eventos_processados"
python producer.py --pedidos 5 --duplicar-a-cada 5
python consumer.py --grupo g-queda --crash-apos 8
python consumer.py --grupo g-queda
```

**Você deve ver:**

1. O producer imprime linhas `[DUPLICADO]` e `36 publicados`: são 30 eventos únicos e 6 reenvios com o mesmo `event_id`.
2. O 1º consumer imprime `*** QUEDA SIMULADA: banco gravado, commit do Kafka NAO feito ***` e termina.
3. O 2º consumer, no mesmo grupo, imprime `[DUPLICADO]` para o evento que voltou, e para os reenvios. **Pode haver até ~45s de silêncio antes da primeira linha aparecer** — o Kafka precisa detectar que o consumer anterior caiu antes de liberar o rebalanceamento para o novo. Não é erro, só espere.

Depois, no banco:

```bash
docker exec -i postgres psql -U delivery -d delivery -c "SELECT count(*) FROM eventos_processados"
```

**Você deve ver:** `30`, o número de eventos **únicos**, mesmo com 36 publicados e uma queda no meio.

**O que isso significa:** na Aula 2 o commit depois do efeito gerava duplicata. Agora a duplicata chega, mas **não tem efeito**: processar duas vezes dá o mesmo resultado que processar uma. Isso é idempotência (slide 18).

---

### Passo 7: evento fora do contrato na DLQ (10 min)

Comece do zero de novo:

```bash
python criar_topicos.py --recriar
docker exec -i postgres psql -U delivery -d delivery -c "TRUNCATE pedidos, eventos_processados"
```

**Rode:**

```bash
python producer.py --pedidos 10 --invalido-a-cada 7 --sem-validar
python consumer.py --grupo g-dlq
```

**Você deve ver:** o producer publica **mesmo os inválidos** (`--sem-validar`). O consumer imprime `-> DLQ: ...` com o motivo, e segue com os próximos eventos: **a fila não trava**.

**Na Kafka UI:** abra o tópico `delivery.pedidos.v1.dlq`, escolha uma mensagem e leia o header **`erro`** (o motivo) e **`origem`** (de onde ela veio).

**O que isso significa:** é o passo 1 do "Quando o contrato quebra mesmo assim" (slide 17): conter, sem travar a partição. Note que o número de rejeitadas é **maior** que o de eventos inválidos: se o `PedidoCriado` é inválido, os eventos seguintes do mesmo pedido também vão para a DLQ (pedido desconhecido). Corrigir e reprocessar ficam para a discussão.

---

### Desafio (5 min): o evento PedidoCancelado

1. Crie `contratos/pedido_cancelado.v1.json`, copiando o formato do `pedido_pronto.v1.json`, com os campos obrigatórios `motivo` e `cancelado_por`.
2. Em `repositorio.py`, inclua `"PedidoCancelado": "CANCELADO"` no dicionário `STATUS`.
3. Crie o arquivo `cancelar.py` ao lado do producer, com um `order_id` que exista no banco (pegue um na consulta do passo 5):

```python
from producer import montar_evento, publicar, producer

publicar(montar_evento("PedidoCancelado", 1, "ped-COLOQUE-O-ID-AQUI", "app-cliente",
                       {"motivo": "desistencia", "cancelado_por": "cliente"}))
producer.flush()
```

4. Rode `python cancelar.py` e depois `python consumer.py --grupo g-cancel --sair-ocioso 8`.
5. Confira no banco: o pedido deve estar com `status = CANCELADO`.

---

## 4. O que você deve ter ao final

- Contratos versionados em `contratos/`, com validação no producer **e** no consumer.
- v1 para v2 compatível; v3 reprovada pelo verificador.
- `eventos_processados` sem duplicatas, mesmo com reenvio e queda do consumer.
- Eventos inválidos na DLQ com o motivo no header, sem travar o fluxo.

## 5. Se algo der errado

| Sintoma | Provável causa | O que fazer |
| --- | --- | --- |
| `Connection refused` na porta 9092 | Kafka ainda subindo ou Docker fechado | Espere 20 s e rode de novo; confira o Docker Desktop |
| Erro ao conectar na porta 5435 | Outro processo já está usando essa porta no host | Remapeie a porta do `postgres` no `docker-compose.yml` (ex. `5436:5432`) e ajuste `DATABASE_URL` |
| `relation "pedidos" does not exist` | As tabelas só são criadas na 1ª subida | `docker compose down -v` e `docker compose up -d` |
| `ModuleNotFoundError` | Faltou instalar uma biblioteca | `pip install confluent-kafka jsonschema psycopg2-binary` |
| `eventos_processados` com mais eventos do que o esperado | Sobraram eventos de passos anteriores | Refaça o reset do passo 6 |

## 6. Limpeza

```bash
docker compose down -v
```
