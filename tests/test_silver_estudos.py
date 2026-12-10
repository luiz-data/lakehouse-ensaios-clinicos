"""Testes locais da Silver com Spark local. O MERGE do Delta NÃO é executado aqui (sem jars do Delta);
a sintaxe do DDL e do MERGE é validada com o parser do Spark."""
import ast
import contextlib
import io
import json
import re
import sys
from pathlib import Path as _P

NOTEBOOKS = _P(__file__).resolve().parent.parent / "notebooks"
import types
from datetime import date

import nbformat
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

NB = str(NOTEBOOKS / "03_silver_estudos.ipynb")
falhas = []


def caso(nome, fn):
    try:
        fn()
        print("OK    ", nome)
    except AssertionError as e:
        falhas.append(nome)
        print("FALHOU", nome, "->", e)
    except Exception as e:  # noqa: BLE001
        falhas.append(nome)
        print("ERRO  ", nome, "->", repr(e)[:400])


def celulas():
    nb = nbformat.read(NB, as_version=4)
    return [c.source for c in nb.cells if c.cell_type == "code"]


CS = celulas()
# 0 params, 1 contrato, 2 funcoes, 3 ler, 4 perfil, 5 dedup, 6 regras, 7 merge, 8 conferir, 9 resumo
assert len(CS) == 10, len(CS)
for c in CS:
    ast.parse(c)


class FakeSpark:
    def __init__(self, colunas_existentes=None):
        self.sqls, self.colunas_existentes = [], colunas_existentes

    def sql(self, q):
        self.sqls.append(q)

    def table(self, nome):
        ddl = self.sqls[-1]
        corpo = ddl.split("(\n", 1)[1].split("\n)\nUSING", 1)[0]
        nomes = [ln.split()[0] for ln in corpo.splitlines() if ln.strip()]
        return types.SimpleNamespace(columns=self.colunas_existentes or nomes)


def montar_ns(condicao="type 2 diabetes", spark=None, fake=None):
    widgets = {"condicao": condicao}
    dbutils = types.SimpleNamespace(
        widgets=types.SimpleNamespace(text=lambda *a, **k: None, get=lambda k: widgets[k])
    )
    ns = {"dbutils": dbutils, "spark": fake or FakeSpark(), "__name__": "teste"}
    exec(compile(CS[0], "params", "exec"), ns)
    exec(compile(CS[1], "contrato", "exec"), ns)
    exec(compile(CS[2], "funcoes", "exec"), ns)
    ns["spark"] = spark  # funções só usam DataFrames
    return ns


def est(nct, status="COMPLETED", fases=("PHASE2",), enroll=100, inicio="2022-01-15", conclusao="2023-01-15",
        primeira="2022-02-01", atualizacao="2023-05-01", classe="INDUSTRY", sponsor="Acme",
        tipo="INTERVENTIONAL", results=True, why=None):
    status_module = {
        "overallStatus": status,
        "startDateStruct": {"date": inicio, "type": "ACTUAL"},
        "primaryCompletionDateStruct": {"date": conclusao, "type": "ESTIMATED"},
        "studyFirstPostDateStruct": {"date": primeira, "type": "ACTUAL"},
        "lastUpdatePostDateStruct": {"date": atualizacao, "type": "ACTUAL"},
    }
    if why:
        status_module["whyStopped"] = why
    return {
        "protocolSection": {
            "identificationModule": {"nctId": nct, "briefTitle": f"Estudo {nct}"},
            "statusModule": status_module,
            "designModule": {"studyType": tipo, "phases": list(fases) if fases is not None else None,
                             "enrollmentInfo": {"count": enroll, "type": "ACTUAL"}},
            "sponsorCollaboratorsModule": {"leadSponsor": {"name": sponsor, "class": classe}},
        },
        "hasResults": results,
    }


def bronze_df(spark, paginas):
    linhas = []
    for p in paginas:
        linhas.append(json.dumps({
            "condicao": "type 2 diabetes", "ano": p.get("ano", 2022), "extraido_em": "2026-12-07",
            "_ingested_at": p["ingested"], "_source_file": p["file"],
            "totalCount": len(p["studies"]), "studies": p["studies"],
        }))
    df = spark.read.json(spark.sparkContext.parallelize(linhas))
    return df.withColumn("_ingested_at", F.col("_ingested_at").cast("timestamp"))


def dados_normais(spark):
    p1 = {"file": "f1", "ingested": "2026-12-07 10:00:00", "studies": [
        est("NCT00000001", atualizacao="2023-01-01"),
        est("NCT00000002", fases=("PHASE3", "PHASE2"), inicio="2022-05", conclusao="2023-06-30"),
        est("NCT00000003", fases=(), enroll=-5),
        est("NCT00000004", inicio="2023-07-01", conclusao="2023-06-15"),
        est("NCT00000005", sponsor="Antigo"),
        est("NCT00000006", status="TERMINATED", why="Funding", results=False, tipo="OBSERVATIONAL"),
        est("NCT00000007", inicio="2022"),
        est("NCT00000008", inicio="2022-06-15", conclusao="2022-06"),
    ]}
    p2 = {"file": "f2", "ingested": "2026-12-08 11:00:00", "studies": [
        est("NCT00000001", atualizacao="2023-05-01"),
        est("NCT00000005", sponsor="Novo"),
    ]}
    return bronze_df(spark, [p1, p2])


def silenciar(fn, *a, **k):
    with contextlib.redirect_stdout(io.StringIO()):
        return fn(*a, **k)


# ------------------------------------------------------------------ testes
def t_contrato(spark):
    fake = FakeSpark()
    ns = montar_ns(spark=spark, fake=fake)
    ddl = fake.sqls[-1]
    corpo = ddl.split("(\n", 1)[1].split("\n)\nUSING", 1)[0]
    nomes = [ln.split()[0] for ln in corpo.splitlines() if ln.strip()]
    assert nomes == ns["COLUNAS"], (nomes, ns["COLUNAS"])
    assert len(nomes) == 26
    assert "nct_id STRING NOT NULL" in ddl
    assert "delta.enableChangeDataFeed = true" in ddl
    # todas as colunas têm COMMENT
    for ln in corpo.splitlines():
        assert "COMMENT '" in ln, ln
    # sintaxe aceita pelo parser do Spark
    spark._jsparkSession.sessionState().sqlParser().parsePlan(ddl)


def t_contrato_divergente(spark):
    try:
        montar_ns(spark=spark, fake=FakeSpark(colunas_existentes=["nct_id", "outra"]))
    except ValueError as e:
        assert "Contrato diferente" in str(e)
        return
    raise AssertionError("não falhou")


def t_merge_sintaxe(spark):
    ns = montar_ns(spark=spark)
    trecho = CS[7].split("def executar_merge")[0]
    ns["atual"] = types.SimpleNamespace(
        select=lambda *a: types.SimpleNamespace(createOrReplaceTempView=lambda n: None))
    exec(compile(trecho, "merge", "exec"), ns)
    sql = ns["MERGE_SQL"]
    assert "ON t.nct_id = s.nct_id" in sql
    assert "WHEN MATCHED AND s.data_atualizacao > t.data_atualizacao THEN UPDATE SET *" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql
    spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)


def t_achatar_e_tipos(spark):
    ns = montar_ns(spark=spark)
    planas = ns["achatar"](dados_normais(spark))
    assert planas.count() == 10, planas.count()
    atual = ns["deduplicar"](planas)
    assert atual.columns == ns["COLUNAS"], atual.columns
    tipos = {f.name: f.dataType.simpleString() for f in atual.schema.fields}
    esperado = {"nct_id": "string", "fases": "array<string>", "fase": "string", "participantes": "bigint",
                "tem_resultados": "boolean", "data_inicio": "date", "data_inicio_parcial": "boolean",
                "data_atualizacao": "date", "ano_publicacao": "int", "dq_participantes_invalido": "boolean",
                "dq_datas_incoerentes": "boolean", "_bronze_ingested_at": "timestamp"}
    for k, v in esperado.items():
        assert tipos[k] == v, (k, tipos[k], v)


def t_deduplicar(spark):
    ns = montar_ns(spark=spark)
    atual = ns["deduplicar"](ns["achatar"](dados_normais(spark)))
    linhas = {r["nct_id"]: r for r in atual.collect()}
    assert len(linhas) == 8 and atual.count() == 8, atual.count()
    assert linhas["NCT00000001"]["data_atualizacao"] == date(2023, 5, 1), "versão mais nova deve vencer"
    assert linhas["NCT00000005"]["patrocinador_nome"] == "Novo", "empate de versão: ingestão mais recente vence"


def t_transformacoes(spark):
    ns = montar_ns(spark=spark)
    atual = ns["deduplicar"](ns["achatar"](dados_normais(spark)))
    r = {x["nct_id"]: x for x in atual.collect()}
    assert r["NCT00000002"]["fase"] == "PHASE2/PHASE3", r["NCT00000002"]["fase"]
    assert r["NCT00000002"]["data_inicio"] == date(2022, 5, 1) and r["NCT00000002"]["data_inicio_parcial"] is True
    assert r["NCT00000002"]["data_conclusao_primaria_parcial"] is False
    assert r["NCT00000003"]["fase"] is None, "fase vazia deve ficar nula"
    assert r["NCT00000003"]["dq_participantes_invalido"] is True
    assert r["NCT00000001"]["dq_participantes_invalido"] is False
    assert r["NCT00000004"]["dq_datas_incoerentes"] is True
    assert r["NCT00000002"]["dq_datas_incoerentes"] is False
    assert r["NCT00000008"]["dq_datas_incoerentes"] is False, "mesmo mês não é incoerência"
    assert r["NCT00000007"]["data_inicio"] is None and r["NCT00000007"]["data_inicio_parcial"] is False
    assert r["NCT00000006"]["motivo_encerramento"] == "Funding" and r["NCT00000006"]["tem_resultados"] is False
    assert r["NCT00000006"]["tipo_estudo"] == "OBSERVATIONAL"


def t_regras_ok(spark):
    ns = montar_ns(spark=spark)
    planas = ns["achatar"](dados_normais(spark))
    atual = ns["deduplicar"](planas)
    v = ns["medir_regras"](planas, atual)
    assert v == {"R1": 0, "R2": 0, "R5": 0, "R3": 1, "R4": 1}, v
    ns["aplicar_regras"](v)  # R3 e R4 só marcam: não levanta


def t_regras_falham(spark):
    ns = montar_ns(spark=spark)
    p = {"file": "f3", "ingested": "2026-12-09 09:00:00", "studies": [
        est("BAD1"),
        est("NCT00000009", atualizacao=None),
        est("NCT00000011", atualizacao="xx"),
        est("NCT00000010", primeira="2021-12-31"),
        est("NCT00000012"),
    ]}
    planas = ns["achatar"](bronze_df(spark, [p]))
    v = ns["medir_regras"](planas, ns["deduplicar"](planas))
    assert v["R1"] == 1 and v["R2"] == 2 and v["R5"] == 1, v
    try:
        ns["aplicar_regras"](v)
    except ValueError as e:
        msg = str(e)
        assert "R1=1" in msg and "R2=2" in msg and "R5=1" in msg and "Nada foi gravado" in msg, msg
        return
    raise AssertionError("não falhou")


def t_perfil_roda(spark):
    ns = montar_ns(spark=spark)
    planas = ns["achatar"](dados_normais(spark))
    saida = io.StringIO()
    with contextlib.redirect_stdout(saida):
        ns["perfil"](planas)
    texto = saida.getvalue()
    assert "Estudos distintos" in texto and "parciais" in texto and "ilegiveis" in texto


def t_sem_segredos_e_regras_declaradas():
    fonte = "\n".join(CS)
    assert "REGRAS = {" in fonte
    for r in ["R1", "R2", "R3", "R4", "R5"]:
        assert f'"{r}"' in fonte
    assert not re.search(r"(token|senha|password|api[_-]?key)\s*=", fonte, re.I)


spark = (SparkSession.builder.master("local[1]").appName("teste_silver")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

for nome, fn in [
    ("contrato: 26 colunas com COMMENT, NOT NULL, CDF e DDL aceito pelo parser", lambda: t_contrato(spark)),
    ("contrato diferente do existente falha", lambda: t_contrato_divergente(spark)),
    ("MERGE: cláusulas esperadas e sintaxe aceita pelo parser", lambda: t_merge_sintaxe(spark)),
    ("achatar e deduplicar: colunas na ordem do contrato e tipos", lambda: t_achatar_e_tipos(spark)),
    ("deduplicar: versão mais nova e desempate por ingestão", lambda: t_deduplicar(spark)),
    ("transformações: fase, datas parciais/ilegíveis, flags R3 e R4", lambda: t_transformacoes(spark)),
    ("regras: contagens e R3/R4 só marcam", lambda: t_regras_ok(spark)),
    ("regras: R1, R2 e R5 falham o Job antes do MERGE", lambda: t_regras_falham(spark)),
    ("perfil roda e mostra nulas, parciais e ilegíveis", lambda: t_perfil_roda(spark)),
    ("regras declaradas e sem segredos", t_sem_segredos_e_regras_declaradas),
]:
    caso(nome, fn)

spark.stop()
print("\nFalhas:", falhas if falhas else "nenhuma")
sys.exit(1 if falhas else 0)
