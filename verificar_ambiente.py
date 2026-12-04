"""Aula 3 - Teste de fumaca do laboratorio (rode ANTES da aula, ~4 min).

Assume `docker compose up -d` ja feito (Kafka + PostgreSQL). Roda os scripts de verdade e
imprime [OK] ou [FALHOU] por etapa, com a dica do que olhar.

ATENCAO: apaga os topicos delivery.pedidos.v1 e esvazia as tabelas pedidos e
eventos_processados. Use apenas no ambiente do laboratorio.

Uso: python verificar_ambiente.py
"""
import os
import re
import subprocess
import sys
import uuid

PY = sys.executable
ENV = {**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUTF8": "1"}
DB_URL = os.getenv("DATABASE_URL", "postgresql://delivery:delivery@localhost:5435/delivery")
falhas = []


def sh(*cmd, timeout=120):
    try:
        r = subprocess.run([PY, "-u", *cmd], capture_output=True, text=True, timeout=timeout,
                           encoding="utf-8", errors="replace", env=ENV)
        return r.returncode, r.stdout + r.stderr
    except subprocess.TimeoutExpired as e:
        return -1, f"(tempo esgotado em {timeout}s) {e.stdout or ''}"


def etapa(nome, ok, dica, detalhe=""):
    print(f"[{'OK' if ok else 'FALHOU'}] {nome}")
    if not ok:
        falhas.append(nome)
        print(f"        dica: {dica}")
        if detalhe:
            print("        " + str(detalhe).strip().replace("\n", "\n        ")[-700:])


def banco(sql):
    import psycopg2
    conn = psycopg2.connect(DB_URL)
    conn.autocommit = True
    try:
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchone() if cur.description else None
    finally:
        conn.close()


def zerar():
    """Recria os topicos e esvazia as tabelas, para cada etapa comecar do zero."""
    sh("criar_topicos.py", "--recriar")
    banco("TRUNCATE pedidos, eventos_processados")


def ler_dlq():
    from confluent_kafka import Consumer
    import time
    c = Consumer({"bootstrap.servers": "localhost:9092", "group.id": f"verifica-dlq-{uuid.uuid4().hex[:6]}",
                  "auto.offset.reset": "earliest"})
    c.subscribe(["delivery.pedidos.v1.dlq"])
    achadas, inicio, ultima = [], time.time(), time.time()
    while time.time() - inicio < 40 and (not achadas or time.time() - ultima < 6):
        m = c.poll(1.0)
        if m is not None and not m.error():
            achadas.append(dict(m.headers() or []))
            ultima = time.time()
    c.close()
    return achadas


def numero(padrao, texto):
    m = re.search(padrao, texto)
    return int(m.group(1)) if m else -1


sufixo = uuid.uuid4().hex[:5]

# 0. dependencias, Kafka e PostgreSQL
try:
    import confluent_kafka, jsonschema, psycopg2  # noqa: E401,F401
    deps = True
except ImportError as e:
    deps = False
    erro_deps = str(e)
etapa("0.a bibliotecas Python instaladas", deps,
      "pip install confluent-kafka jsonschema psycopg2-binary", "" if deps else erro_deps)
if not deps:
    print("\nInstale as bibliotecas e rode de novo.")
    sys.exit(1)

rc, out = sh("criar_topicos.py")
etapa("0.b Kafka responde e os topicos existem", rc == 0 and "Traceback" not in out,
      "docker compose up -d feito? Aguarde 20s e tente de novo; porta 9092 livre?", out)
try:
    n = banco("SELECT count(*) FROM pedidos")[0]
    banco("SELECT count(*) FROM eventos_processados")
    etapa("0.c PostgreSQL responde e as tabelas existem", True, "")
except Exception as e:
    etapa("0.c PostgreSQL responde e as tabelas existem", False,
          "container postgres no ar? porta 5435 livre no host? init.sql so roda na 1a subida: "
          "docker compose down -v e suba de novo", e)

# 1. contrato
rc, out = sh("testar_contrato.py")
etapa("1. contrato: 1 evento valido e 2 invalidos com mensagem de erro",
      rc == 0 and out.count("[VALIDO]") == 1 and out.count("[INVALIDO]") == 2,
      "esperado 1 [VALIDO] e 2 [INVALIDO]. A pasta contratos/ esta completa?", out)

# 2. evolucao
rc, out = sh("compatibilidade.py", "contratos/pedido_criado.v1.json", "contratos/pedido_criado.v2.json")
etapa("2.a v1 -> v2 e COMPATIVEL (so adiciona campo opcional)", rc == 0 and "COMPATIVEL" in out,
      "esperado COMPATIVEL", out)
rc, out = sh("compatibilidade.py", "contratos/pedido_criado.v1.json", "contratos/exemplos/pedido_criado.v3_quebrado.json")
etapa("2.b v1 -> v3_quebrado e INCOMPATIVEL (codigo 1)", rc == 1 and "INCOMPATIVEL" in out,
      "esperado INCOMPATIVEL e exit 1", out)

# 3. producer valida na origem
zerar()
rc, out = sh("producer.py", "--pedidos", "3", "--intervalo", "0")
etapa("3.a producer publica 3 pedidos validos (18 eventos)", rc == 0 and "18 publicados, 0 barrados" in out,
      "esperado '18 publicados, 0 barrados na origem'", out)
rc, out = sh("producer.py", "--pedidos", "3", "--intervalo", "0", "--invalido-a-cada", "7")
etapa("3.b producer barra evento invalido na origem", rc == 0 and "[BARRADO NA ORIGEM]" in out,
      "esperado linhas [BARRADO NA ORIGEM] e menos de 18 publicados", out)

# 4. fluxo completo Kafka -> PostgreSQL
zerar()
sh("producer.py", "--pedidos", "5", "--intervalo", "0")
rc, out = sh("consumer.py", "--grupo", f"v-fluxo-{sufixo}", "--sair-ocioso", "8", timeout=150)
try:
    eventos = banco("SELECT count(*) FROM eventos_processados")[0]
    entregues = banco("SELECT count(*) FROM pedidos WHERE status = 'ENTREGUE'")[0]
except Exception as e:
    eventos, entregues = -1, -1
etapa("4. consumer grava 30 eventos e 5 pedidos ENTREGUE no PostgreSQL", eventos == 30 and entregues == 5,
      f"esperado 30 eventos e 5 ENTREGUE; obtido {eventos} e {entregues}. Veja a saida do consumer", out)

# 5. duplicata + queda entre o banco e o commit
zerar()
rc, out = sh("producer.py", "--pedidos", "5", "--intervalo", "0", "--duplicar-a-cada", "5")
publicados = numero(r"(\d+) publicados", out)
duplicados_prod = out.count("[DUPLICADO]")
unicos = publicados - duplicados_prod
g = f"v-queda-{sufixo}"
rc1, out1 = sh("consumer.py", "--grupo", g, "--crash-apos", "8", timeout=150)
etapa("5.a consumer cai depois do banco e antes do commit (codigo 1)", rc1 == 1 and "QUEDA SIMULADA" in out1,
      "esperado exit 1 e a mensagem QUEDA SIMULADA", out1)
rc2, out2 = sh("consumer.py", "--grupo", g, "--sair-ocioso", "60", timeout=150)
contagem = banco("SELECT count(*) FROM eventos_processados")[0]
etapa("5.b ao reiniciar, o evento volta e e reconhecido como [DUPLICADO]", "[DUPLICADO]" in out2,
      "esperado pelo menos 1 [DUPLICADO] na saida", out2)
etapa(f"5.c eventos_processados = eventos UNICOS publicados ({unicos})", contagem == unicos,
      f"obtido {contagem}. A idempotencia falhou ou o producer nao publicou o esperado", f"publicados={publicados} dup={duplicados_prod}")

# 6. evento fora do contrato vai para a DLQ com o motivo
zerar()
sh("producer.py", "--pedidos", "10", "--intervalo", "0", "--invalido-a-cada", "7", "--sem-validar")
rc, out = sh("consumer.py", "--grupo", f"v-dlq-{sufixo}", "--sair-ocioso", "8", timeout=150)
rejeitadas = numero(r"rejeitadas=(\d+)", out)
etapa("6.a consumer rejeita eventos invalidos sem travar", rejeitadas >= 1 and "-> DLQ" in out,
      "esperado rejeitadas >= 1 e linhas '-> DLQ'", out)
try:
    headers = ler_dlq()
    ok_dlq = len(headers) >= 1 and all("erro" in h for h in headers)
except Exception as e:
    headers, ok_dlq = [], False
etapa("6.b a DLQ tem os eventos, com o motivo no header 'erro'", ok_dlq,
      "esperado >= 1 mensagem em delivery.pedidos.v1.dlq com header erro. Confira na Kafka UI (localhost:8080)",
      f"{len(headers)} mensagens lidas")

print()
if falhas:
    print(f"{len(falhas)} etapa(s) falharam: {falhas}\nMande esta saida para corrigir antes da aula.")
    sys.exit(1)
print("Tudo certo: o laboratorio funciona neste ambiente.")
