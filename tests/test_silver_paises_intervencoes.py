"""Testes locais do notebook de países e intervenções. MERGE/Delta não rodam aqui: sintaxe pelo parser do Spark."""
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

NB = str(NOTEBOOKS / "03_silver_estudos_paises_intervencoes.ipynb")
falhas = []


def caso(nome, fn):
    try:
        fn()
        print("\nOK    ", nome)
    except AssertionError as e:
        falhas.append(nome)
        print("\nFALHOU", nome, "->", e)
    except Exception as e:  # noqa: BLE001
        falhas.append(nome)
        print("\nERRO  ", nome, "->", repr(e)[:500])


nb = nbformat.read(NB, as_version=4)
CS = [c.source for c in nb.cells if c.cell_type == "code"]
assert len(CS) == 10, len(CS)  # params, contrato, funcoes, ler, perfil, regras, merge p, merge i, conferir, resumo
for c in CS:
    ast.parse(c)

spark = (SparkSession.builder.master("local[1]").appName("teste_filhas")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


class FakeSpark:
    """Intercepta DDL (valida sintaxe e lembra colunas) e mapeia nomes de tabelas para views."""

    def __init__(self, real, bronze_view, pai_view):
        self.real, self.sqls, self.colunas = real, [], {}
        self.mapa = {"ensaios_clinicos.bronze.estudos_type_2_diabetes": bronze_view,
                     "ensaios_clinicos.silver.estudos": pai_view}

    def sql(self, q):
        self.sqls.append(q)
        self.real._jsparkSession.sessionState().sqlParser().parsePlan(q)
        m = re.search(r"CREATE TABLE IF NOT EXISTS (\S+) \(\n(.*)\n\)\nUSING", q, re.S)
        if m:
            self.colunas[m.group(1)] = [ln.split()[0] for ln in m.group(2).splitlines() if ln.strip()]
        return None

    def table(self, n):
        if n in self.colunas:
            return types.SimpleNamespace(columns=self.colunas[n])
        return self.real.table(self.mapa[n])


def est(nct, upd="2023-01-01", locais=None, intervs=None):
    p = {"identificationModule": {"nctId": nct}, "statusModule": {"lastUpdatePostDateStruct": {"date": upd}}}
    if locais is not None:
        p["contactsLocationsModule"] = {"locations": locais}
    if intervs is not None:
        p["armsInterventionsModule"] = {"interventions": intervs}
    return {"protocolSection": p}


def bronze_df(paginas):
    linhas = []
    for p in paginas:
        linhas.append(json.dumps({"condicao": "type 2 diabetes", "ano": 2022, "_ingested_at": p["ing"],
                                  "_source_file": p["file"], "studies": p["studies"]}))
    df = spark.read.json(spark.sparkContext.parallelize(linhas))
    return df.withColumn("_ingested_at", F.col("_ingested_at").cast("timestamp"))


def L(pais, **kw):
    d = {"country": pais}
    d.update(kw)
    return d


def I(nome, tipo="DRUG"):
    return {"name": nome, "type": tipo}


def dados_normais():
    p1 = {"file": "f1", "ing": "2026-12-07 10:00:00", "studies": [
        est("NCT00000001", "2023-01-01", [L("Brazil"), L("Brazil"), L("United States")], [I("Metformin"), I("Placebo", "DRUG")]),
        est("NCT00000002", "2023-01-01", [L(" Brazil "), L(None), L("")], [I("placebo"), I("Placebo "), I(None), I("  "), I("Diet", None)]),
        est("NCT00000003", "2023-01-01", None, None),  # sem locais nem intervenções
        est("NCT00000004", "2023-01-01", [], []),
    ]}
    p2 = {"file": "f2", "ing": "2026-12-08 10:00:00", "studies": [
        est("NCT00000001", "2023-06-01", [L("Brazil"), L("Canada")], [I("Metformin")]),  # versão mais nova substitui
    ]}
    return bronze_df([p1, p2])


PAI_COLS = ["nct_id"]


def montar(df_bronze, ids_pai):
    df_bronze.createOrReplaceTempView("bronze_vw")
    spark.createDataFrame([(i,) for i in ids_pai], PAI_COLS).createOrReplaceTempView("pai_vw")
    fake = FakeSpark(spark, "bronze_vw", "pai_vw")
    widgets = {"condicao": "type 2 diabetes"}
    dbutils = types.SimpleNamespace(widgets=types.SimpleNamespace(text=lambda *a, **k: None, get=lambda k: widgets[k]))
    ns = {"dbutils": dbutils, "spark": fake, "__name__": "teste"}
    saida = io.StringIO()
    with contextlib.redirect_stdout(saida):
        for i in (0, 1, 2, 3):
            exec(compile(CS[i], f"cel{i}", "exec"), ns)
    return ns, fake


def t_contrato():
    ns, fake = montar(dados_normais(), ["NCT00000001", "NCT00000002", "NCT00000003", "NCT00000004"])
    assert fake.colunas["ensaios_clinicos.silver.estudos_paises"] == ns["COLUNAS_PAISES"]
    assert fake.colunas["ensaios_clinicos.silver.estudos_intervencoes"] == ns["COLUNAS_INTERVENCOES"]
    for ddl in fake.sqls:
        if "CREATE TABLE" in ddl:
            corpo = ddl.split("(\n", 1)[1].split("\n)\nUSING", 1)[0]
            for ln in corpo.splitlines():
                assert "COMMENT '" in ln, ln
            assert "delta.enableChangeDataFeed = true" in ddl and "NOT NULL" in ddl


def t_contrato_divergente():
    try:
        ns, fake = montar(dados_normais(), ["NCT00000001"])
        fake.colunas.clear()
        fake.colunas["ensaios_clinicos.silver.estudos_paises"] = ["x"]
        fake_sql = fake.sql
        fake.sql = lambda q: None  # a tabela "já existe" com outro desenho
        exec(compile(CS[1], "contrato", "exec"), ns)
    except ValueError as e:
        assert "Contrato diferente" in str(e)
        return
    raise AssertionError("não falhou")


def t_extracao():
    ns, _ = montar(dados_normais(), ["NCT00000001", "NCT00000002", "NCT00000003", "NCT00000004"])
    estudos = ns["estudos_da_bronze"](spark.table("bronze_vw"))
    assert estudos.count() == 4, estudos.count()
    um = {r["nct_id"]: r for r in estudos.collect()}
    assert um["NCT00000001"]["data_atualizacao"] == date(2023, 6, 1), "a versão mais nova vence"
    pb = ns["paises_brutos"](estudos)
    paises = ns["montar_paises"](pb)
    assert paises.columns == ns["COLUNAS_PAISES"]
    d = {(r["nct_id"], r["pais"]): r["qtd_locais"] for r in paises.collect()}
    assert d == {("NCT00000001", "Brazil"): 1, ("NCT00000001", "Canada"): 1, ("NCT00000002", "Brazil"): 1}, d
    assert pb.filter(ns["em_branco"]("pais")).count() == 2, "nulo e vazio"
    ib = ns["intervencoes_brutas"](estudos)
    iv = ns["montar_intervencoes"](ib)
    assert iv.columns == ns["COLUNAS_INTERVENCOES"]
    d = {(r["nct_id"], r["intervencao_nome"], r["intervencao_tipo"]): r["intervencao_nome_normalizado"]
         for r in iv.collect()}
    assert d == {("NCT00000001", "Metformin", "DRUG"): "metformin",
                 ("NCT00000002", "placebo", "DRUG"): "placebo",
                 ("NCT00000002", "Placebo", "DRUG"): "placebo",
                 ("NCT00000002", "Diet", "NAO_INFORMADO"): "diet"}, d
    assert ib.filter(ns["em_branco"]("intervencao_nome")).count() == 2


def t_pais_dentro_do_mesmo_estudo_conta_uma_vez():
    ns, _ = montar(dados_normais(), ["NCT00000001"])
    # estudo 1 (versão nova) tem Brazil e Canada; versão antiga com 2 Brazil e 1 US não deve aparecer
    estudos = ns["estudos_da_bronze"](spark.table("bronze_vw"))
    p = ns["montar_paises"](ns["paises_brutos"](estudos))
    assert p.filter("pais = 'United States'").count() == 0
    assert p.filter("nct_id = 'NCT00000001'").count() == 2


def t_regras_ok():
    ns, _ = montar(dados_normais(), ["NCT00000001", "NCT00000002", "NCT00000003", "NCT00000004"])
    estudos = ns["estudos_da_bronze"](spark.table("bronze_vw"))
    pb, ib = ns["paises_brutos"](estudos), ns["intervencoes_brutas"](estudos)
    p, i = ns["montar_paises"](pb), ns["montar_intervencoes"](ib)
    v = ns["medir_regras"](pb, ib, p, i, spark.table("pai_vw"))
    assert v == {"F1_paises": 0, "F1_intervencoes": 0, "F4_paises": 0, "F4_intervencoes": 0, "F2": 2, "F3": 2}, v
    ns["aplicar_regras"](v)  # F2 e F3 só contam


def t_orfao_falha():
    ns, _ = montar(dados_normais(), ["NCT00000002", "NCT00000003", "NCT00000004"])  # falta o 1 no pai
    estudos = ns["estudos_da_bronze"](spark.table("bronze_vw"))
    pb, ib = ns["paises_brutos"](estudos), ns["intervencoes_brutas"](estudos)
    p, i = ns["montar_paises"](pb), ns["montar_intervencoes"](ib)
    v = ns["medir_regras"](pb, ib, p, i, spark.table("pai_vw"))
    assert v["F1_paises"] == 1 and v["F1_intervencoes"] == 1, v
    try:
        ns["aplicar_regras"](v)
    except ValueError as e:
        assert "F1_paises=1" in str(e) and "Nada foi gravado" in str(e)
        return
    raise AssertionError("não falhou")


def t_f4_detecta_duplicata():
    ns, _ = montar(dados_normais(), ["NCT00000001"])
    dup = spark.createDataFrame([("N", "BR"), ("N", "BR"), ("N", "US")], ["nct_id", "pais"])
    assert ns["excesso_de_chave"](dup, ["nct_id", "pais"]) == 1


def t_merge_sql():
    ns, _ = montar(dados_normais(), ["NCT00000001"])
    sql = ns["merge_sql"]("ensaios_clinicos.silver.estudos_paises", "origem_paises", ["nct_id", "pais"])
    assert "ON t.nct_id = s.nct_id AND t.pais = s.pais" in sql
    assert "WHEN MATCHED AND s.data_atualizacao > t.data_atualizacao THEN UPDATE SET *" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql
    assert "WHEN NOT MATCHED BY SOURCE AND t.condicao = 'type 2 diabetes' THEN DELETE" in sql
    spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)
    sql2 = ns["merge_sql"]("t", "o", ["nct_id", "intervencao_nome", "intervencao_tipo"])
    assert "t.intervencao_nome = s.intervencao_nome AND t.intervencao_tipo = s.intervencao_tipo" in sql2
    spark._jsparkSession.sessionState().sqlParser().parsePlan(sql2)


def t_merge_escapa_aspas_da_condicao():
    ns, _ = montar(dados_normais(), ["NCT00000001"])
    ns["CONDICAO"] = "crohn's disease"
    sql = ns["merge_sql"]("t", "o", ["nct_id"])
    assert "t.condicao = 'crohn''s disease'" in sql, sql


def _destino(n_ok=20, n_outra=5):
    linhas = [(f"NCT{i:08d}", "type 2 diabetes", "BR") for i in range(n_ok)]
    linhas += [(f"NCT9{i:07d}", "asthma", "BR") for i in range(n_outra)]
    spark.createDataFrame(linhas, "nct_id string, condicao string, pais string").createOrReplaceTempView("destino_vw")


def _origem(faltam=0, n_ok=20):
    linhas = [(f"NCT{i:08d}", "BR") for i in range(faltam, n_ok)]
    return spark.createDataFrame(linhas, ["nct_id", "pais"])


def _ns_trava():
    ns, fake = montar(dados_normais(), ["NCT00000001"])
    fake.mapa["ensaios_clinicos.silver.estudos_paises"] = "destino_vw"
    fake.colunas.pop("ensaios_clinicos.silver.estudos_paises", None)
    return ns


def t_trava_conta_so_a_condicao_e_respeita_limite():
    ns = _ns_trava()
    _destino()
    assert ns["travar_exclusao"]("ensaios_clinicos.silver.estudos_paises", _origem(0), ["nct_id", "pais"]) == 0, \
        "linhas de outra condição não podem contar"
    # 1 de 20 = 5%: exatamente o limite, passa
    assert ns["travar_exclusao"]("ensaios_clinicos.silver.estudos_paises", _origem(1), ["nct_id", "pais"]) == 1
    # 2 de 20 = 10%: acima do limite, falha antes de gravar
    try:
        ns["travar_exclusao"]("ensaios_clinicos.silver.estudos_paises", _origem(2), ["nct_id", "pais"])
    except ValueError as e:
        assert "Nada foi gravado" in str(e) and "2 de 20" in str(e), str(e)
        return
    raise AssertionError("não falhou")


def t_trava_origem_vazia_e_tabela_vazia():
    ns = _ns_trava()
    _destino()
    vazia = _origem(0).filter("1 = 0")
    try:
        ns["travar_exclusao"]("ensaios_clinicos.silver.estudos_paises", vazia, ["nct_id", "pais"])
    except ValueError:
        pass
    else:
        raise AssertionError("origem vazia apagaria tudo e não falhou")
    _destino(n_ok=0, n_outra=0)  # tabela vazia (primeira carga)
    assert ns["travar_exclusao"]("ensaios_clinicos.silver.estudos_paises", vazia, ["nct_id", "pais"]) == 0


def t_carregar_confere_apagadas_e_idempotencia():
    ns = _ns_trava()
    _destino()
    estudos = ns["estudos_da_bronze"](spark.table("bronze_vw"))
    paises = ns["montar_paises"](ns["paises_brutos"](estudos))
    tabela = "ensaios_clinicos.silver.estudos_paises"
    ns["travar_exclusao"] = lambda *a, **k: 3  # a trava previu 3 linhas a apagar

    def com(m1, m2):
        respostas = iter([m1, m2])
        ns["executar_merge"] = lambda *a, **k: next(respostas)
        return ns["carregar"](tabela, paises, "origem_paises", ["nct_id", "pais"], ns["COLUNAS_PAISES"])

    zero = {"num_affected_rows": 0, "num_updated_rows": 0, "num_inserted_rows": 0, "num_deleted_rows": 0}
    ok = {"num_affected_rows": 5, "num_updated_rows": 1, "num_inserted_rows": 1, "num_deleted_rows": 3}
    assert com(ok, zero) == (ok, zero)
    for m1, m2, trecho in [
        (dict(ok, num_deleted_rows=2), zero, "trava previu 3"),
        (ok, dict(zero, num_affected_rows=1), "segundo MERGE alterou 1"),
    ]:
        try:
            com(m1, m2)
        except ValueError as e:
            assert trecho in str(e), str(e)
        else:
            raise AssertionError(f"não falhou: {trecho}")


def t_coluna_condicao_nas_tabelas():
    ns, _ = montar(dados_normais(), ["NCT00000001", "NCT00000002"])
    estudos = ns["estudos_da_bronze"](spark.table("bronze_vw"))
    p = ns["montar_paises"](ns["paises_brutos"](estudos))
    i = ns["montar_intervencoes"](ns["intervencoes_brutas"](estudos))
    for df in (p, i):
        assert {r["condicao"] for r in df.collect()} == {"type 2 diabetes"}
        assert df.columns[:2] == ["nct_id", "condicao"]


def t_perfil_roda():
    ns, _ = montar(dados_normais(), ["NCT00000001", "NCT00000002", "NCT00000003", "NCT00000004"])
    saida = io.StringIO()
    with contextlib.redirect_stdout(saida):
        exec(compile(CS[4], "perfil", "exec"), ns)
        exec(compile(CS[5], "regras", "exec"), ns)
    t = saida.getvalue()
    assert "Estudos com ao menos um país" in t and "F2" in t and "nenhuma regra de FALHAR" in t, t[-400:]


def t_campos_ausentes():
    """Bronze sem locais nem intervenções em nenhum estudo: tabelas vazias, sem erro."""
    p = {"file": "f1", "ing": "2026-12-07 10:00:00", "studies": [est("NCT00000009")]}
    ns, _ = montar(bronze_df([p]), ["NCT00000009"])
    estudos = ns["estudos_da_bronze"](spark.table("bronze_vw"))
    assert ns["montar_paises"](ns["paises_brutos"](estudos)).count() == 0
    assert ns["montar_intervencoes"](ns["intervencoes_brutas"](estudos)).count() == 0


def t_estatico():
    fonte = "\n".join(CS)
    assert not re.search(r"(token|senha|password|api[_-]?key)\s*=", fonte, re.I)
    assert "REGRAS = {" in fonte and fonte.count("merge_sql(") >= 2


for nome, fn in [
    ("contrato das duas tabelas: COMMENT, NOT NULL, CDF, colunas na ordem", t_contrato),
    ("contrato diferente do existente falha", t_contrato_divergente),
    ("extração: versão mais nova, países por estudo, limpeza de nomes e tipos", t_extracao),
    ("país repetido no mesmo estudo conta uma vez; versão antiga some", t_pais_dentro_do_mesmo_estudo_conta_uma_vez),
    ("regras: F2 e F3 contam, F1 e F4 zerados", t_regras_ok),
    ("regra F1: órfão falha antes de gravar", t_orfao_falha),
    ("regra F4 detecta chave duplicada", t_f4_detecta_duplicata),
    ("MERGE: cláusulas (inclusive apagar) e sintaxe aceita pelo parser", t_merge_sql),
    ("MERGE escapa aspas da condição", t_merge_escapa_aspas_da_condicao),
    ("trava: conta só a condição e respeita o limite de 5%", t_trava_conta_so_a_condicao_e_respeita_limite),
    ("trava: origem vazia falha e tabela vazia passa", t_trava_origem_vazia_e_tabela_vazia),
    ("carregar confere apagadas previstas e idempotência", t_carregar_confere_apagadas_e_idempotencia),
    ("tabelas filhas têm a coluna condicao", t_coluna_condicao_nas_tabelas),
    ("perfil e regras rodam de ponta a ponta até o gate", t_perfil_roda),
    ("Bronze sem locais e intervenções gera tabelas vazias", t_campos_ausentes),
    ("sem segredos e regras declaradas", t_estatico),
]:
    caso(nome, fn)

spark.stop()
print("\nFalhas:", falhas if falhas else "nenhuma")
sys.exit(1 if falhas else 0)
