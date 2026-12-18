"""Testes locais do notebook de países e intervenções (carga incremental). O MERGE do Delta não roda aqui:
a sintaxe é validada pelo parser do Spark e o MERGE de verdade é provado em test_idempotencia_merge.py."""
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
assert len(CS) == 7, len(CS)  # params, contrato, funcoes, streaming, perfil, conferir, resumo
for c in CS:
    ast.parse(c)

spark = (SparkSession.builder.master("local[1]").appName("teste_filhas")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

BRONZE_T = "ensaios_clinicos.bronze.estudos_type_2_diabetes"
PAI_T = "ensaios_clinicos.silver.estudos"
PAISES_T = "ensaios_clinicos.silver.estudos_paises"
INTERV_T = "ensaios_clinicos.silver.estudos_intervencoes"
LOG_T = "ensaios_clinicos.ops.silver_lotes"


class FakeSpark:
    """Intercepta DDL (valida sintaxe e lembra colunas) e mapeia nomes de tabelas para views."""

    def __init__(self, real, mapa):
        self.real, self.sqls, self.colunas, self.mapa = real, [], {}, mapa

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


class MapaSpark:
    """Só mapeia nomes de tabelas para views (para os testes de carregar, dos lotes e do resumo)."""

    def __init__(self, real, mapa):
        self.real, self.mapa = real, mapa

    def table(self, n):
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


VERSAO_PAI = {"NCT00000001": "2023-06-01", "NCT00000002": "2023-01-01", "NCT00000003": "2023-01-01",
              "NCT00000004": "2023-01-01"}


def pai_view(versoes):
    linhas = [(n, "type 2 diabetes", date.fromisoformat(v)) for n, v in versoes.items()]
    spark.createDataFrame(linhas, "nct_id string, condicao string, data_atualizacao date").createOrReplaceTempView("pai_vw")


def montar(df_bronze, versoes=None):
    """Roda params, contrato e funções (células 0 a 2). Devolve o namespace e o FakeSpark."""
    df_bronze.createOrReplaceTempView("bronze_vw")
    pai_view(VERSAO_PAI if versoes is None else versoes)
    fake = FakeSpark(spark, {BRONZE_T: "bronze_vw", PAI_T: "pai_vw"})
    widgets = {"condicao": "type 2 diabetes"}
    dbutils = types.SimpleNamespace(widgets=types.SimpleNamespace(text=lambda *a, **k: None, get=lambda k: widgets[k]))
    ns = {"dbutils": dbutils, "spark": fake, "__name__": "teste"}
    saida = io.StringIO()
    with contextlib.redirect_stdout(saida):
        for i in (0, 1, 2):
            exec(compile(CS[i], f"cel{i}", "exec"), ns)
    return ns, fake


def preparar(ns):
    """Estudos, países e intervenções do lote inteiro, já comparados com o pai."""
    estudos = ns["estudos_do_lote"](spark.table("bronze_vw"))
    sit = ns["comparar_versoes"](estudos, spark.table("pai_vw"))
    vig = sit.filter("situacao = 'VIGENTE'")
    pb, ib = ns["paises_brutos"](vig), ns["intervencoes_brutas"](vig)
    return estudos, sit, vig, pb, ib, ns["montar_paises"](pb), ns["montar_intervencoes"](ib)


def t_contrato():
    ns, fake = montar(dados_normais())
    assert fake.colunas[PAISES_T] == ns["COLUNAS_PAISES"]
    assert fake.colunas[INTERV_T] == ns["COLUNAS_INTERVENCOES"]
    for ddl in fake.sqls:
        if "CREATE TABLE" in ddl:
            corpo = ddl.split("(\n", 1)[1].split("\n)\nUSING", 1)[0]
            for ln in corpo.splitlines():
                assert "COMMENT '" in ln, ln
            assert "delta.enableChangeDataFeed = true" in ddl and "NOT NULL" in ddl
    assert f"DESCRIBE TABLE {LOG_T}" in fake.sqls, "o contrato deve conferir a tabela de log"


def t_contrato_divergente():
    try:
        ns, fake = montar(dados_normais(), {"NCT00000001": "2023-06-01"})
        fake.colunas.clear()
        fake.colunas[PAISES_T] = ["x"]
        fake.sql = lambda q: None  # a tabela "já existe" com outro desenho
        exec(compile(CS[1], "contrato", "exec"), ns)
    except ValueError as e:
        assert "Contrato diferente" in str(e)
        return
    raise AssertionError("não falhou")


def t_extracao():
    ns, _ = montar(dados_normais())
    estudos = ns["estudos_do_lote"](spark.table("bronze_vw"))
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
    ns, _ = montar(dados_normais())
    estudos = ns["estudos_do_lote"](spark.table("bronze_vw"))
    p = ns["montar_paises"](ns["paises_brutos"](estudos))
    assert p.filter("pais = 'United States'").count() == 0, "versão antiga do mesmo lote some"
    assert p.filter("nct_id = 'NCT00000001'").count() == 2


def t_comparar_versoes():
    pai = {"NCT00000001": "2023-06-01",   # igual ao lote: VIGENTE
           "NCT00000002": "2022-12-01",   # pai mais velho que o lote: ADIANTADO
           "NCT00000003": "2023-03-01"}   # pai mais novo que o lote: ANTIGA (versão atrasada)
    ns, _ = montar(dados_normais(), pai)                                    # NCT00000004 não está no pai: ORFAO
    sit = ns["comparar_versoes"](ns["estudos_do_lote"](spark.table("bronze_vw")), spark.table("pai_vw"))
    d = {r["nct_id"]: r["situacao"] for r in sit.collect()}
    assert d == {"NCT00000001": "VIGENTE", "NCT00000002": "ADIANTADO", "NCT00000003": "ANTIGA",
                 "NCT00000004": "ORFAO"}, d


def t_regras_ok():
    ns, _ = montar(dados_normais())
    _, sit, _, pb, ib, p, i = preparar(ns)
    v = ns["medir_regras"](sit, pb, ib, p, i)
    assert v == {"F1": 0, "F5": 0, "F4_paises": 0, "F4_intervencoes": 0, "F2": 2, "F3": 2}, v
    ns["aplicar_regras"](v)  # F2 e F3 só contam


def t_orfao_e_adiantado_falham():
    ns, _ = montar(dados_normais(), {"NCT00000002": "2022-12-01", "NCT00000003": "2023-01-01",
                                     "NCT00000004": "2023-01-01"})  # falta o 1 (órfão); o 2 está atrasado no pai
    _, sit, _, pb, ib, p, i = preparar(ns)
    v = ns["medir_regras"](sit, pb, ib, p, i)
    assert v["F1"] == 1 and v["F5"] == 1, v
    try:
        ns["aplicar_regras"](v)
    except ValueError as e:
        assert "F1=1" in str(e) and "F5=1" in str(e) and "Nada foi gravado" in str(e), str(e)
        return
    raise AssertionError("não falhou")


def t_f4_detecta_duplicata():
    ns, _ = montar(dados_normais())
    dup = spark.createDataFrame([("N", "BR"), ("N", "BR"), ("N", "US")], ["nct_id", "pais"])
    assert ns["excesso_de_chave"](dup, ["nct_id", "pais"]) == 1


def t_merge_sql():
    ns, _ = montar(dados_normais())
    sql = ns["merge_sql"](PAISES_T, "origem_paises", ["nct_id", "pais"], ns["COLUNAS_PAISES"])
    assert "ON t.nct_id = s.nct_id AND t.pais = s.pais" in sql
    assert "WHEN MATCHED AND s._acao = 'DELETE' THEN DELETE" in sql
    assert "WHEN MATCHED AND s._acao = 'UPSERT' AND s.data_atualizacao > t.data_atualizacao THEN UPDATE SET" in sql
    assert "t.qtd_locais = s.qtd_locais" in sql and "t.nct_id = s.nct_id," not in sql, "a chave não entra no SET"
    assert "WHEN NOT MATCHED AND s._acao = 'UPSERT' THEN INSERT (nct_id, condicao, pais" in sql
    assert "NOT MATCHED BY SOURCE" not in sql, "o DELETE é por estudo do lote, nunca contra a tabela inteira"
    spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)
    sql2 = ns["merge_sql"]("t", "o", ["nct_id", "intervencao_nome", "intervencao_tipo"], ns["COLUNAS_INTERVENCOES"])
    assert "t.intervencao_nome = s.intervencao_nome AND t.intervencao_tipo = s.intervencao_tipo" in sql2
    spark._jsparkSession.sessionState().sqlParser().parsePlan(sql2)


def _linha_pais(nct, pais, versao, condicao="type 2 diabetes"):
    return (nct, condicao, pais, 1, date.fromisoformat(versao), "f", None)


def _df_paises(linhas):
    return spark.createDataFrame(linhas, "nct_id string, condicao string, pais string, qtd_locais int, "
                                         "data_atualizacao date, _source_file string, _bronze_ingested_at timestamp")


def t_montar_origem_troca_por_estudo():
    ns, _ = montar(dados_normais())
    alvo = _df_paises([
        _linha_pais("NCT1", "Brazil", "2023-01-01"), _linha_pais("NCT1", "Chile", "2023-01-01"),   # NCT1 perde o Chile
        _linha_pais("NCT2", "Brazil", "2023-01-01"),                                              # NCT2 não muda
        _linha_pais("NCT3", "Peru", "2023-01-01"),                                                # NCT3 fica sem países
        _linha_pais("NCT9", "Brazil", "2023-01-01", condicao="asthma"),                           # outra condição: intocada
    ]).filter("condicao = 'type 2 diabetes'")
    novo = _df_paises([
        _linha_pais("NCT1", "Brazil", "2023-06-01"), _linha_pais("NCT1", "Argentina", "2023-06-01"),
        _linha_pais("NCT2", "Brazil", "2023-01-01"),
        _linha_pais("NCT4", "Canada", "2023-02-01"),
    ])
    vigentes = spark.createDataFrame(
        [("NCT1", date(2023, 6, 1)), ("NCT2", date(2023, 1, 1)), ("NCT3", date(2023, 6, 1)), ("NCT4", date(2023, 2, 1))],
        "nct_id string, data_atualizacao date")
    plano, saem = ns["montar_origem"](alvo, novo, vigentes, ["nct_id", "pais"], ns["COLUNAS_PAISES"])
    assert plano.columns == ns["COLUNAS_PAISES"] + ["_acao"]
    d = {(r["nct_id"], r["pais"], r["_acao"]) for r in plano.collect()}
    assert d == {("NCT1", "Brazil", "UPSERT"), ("NCT1", "Argentina", "UPSERT"), ("NCT4", "Canada", "UPSERT"),
                 ("NCT1", "Chile", "DELETE"), ("NCT3", "Peru", "DELETE")}, d
    assert {(r["nct_id"], r["pais"]) for r in saem.collect()} == {("NCT1", "Chile"), ("NCT3", "Peru")}
    # NCT2 (mesma versão) não entra: é o que torna a repetição inofensiva
    assert not any(r["nct_id"] == "NCT2" for r in plano.collect())


def t_trava():
    ns, _ = montar(dados_normais())
    assert ns["travar_exclusao"](0, 0) == 0, "primeira carga (tabela vazia) passa"
    assert ns["travar_exclusao"](1, 20) == 0.05, "1 de 20 = 5%: exatamente o limite, passa"
    try:
        ns["travar_exclusao"](2, 20)
    except ValueError as e:
        assert "Nada foi gravado" in str(e) and "2 de 20" in str(e), str(e)
        return
    raise AssertionError("2 de 20 (10%) devia falhar")


class Ganchos:
    """Troca MERGE e log por registros, para testar o fluxo sem Delta."""

    def __init__(self, ns, apagadas=None):
        self.registros, self.merges = [], []
        ns["registrar"] = lambda sp, lote, tabela, m: self.registros.append((lote, tabela, dict(m)))

        def merge(sp, tabela, origem, chaves, colunas):
            self.merges.append((tabela, spark.table(origem).filter("_acao = 'DELETE'").count()))
            n = self.merges[-1][1] if apagadas is None else apagadas
            return {"num_affected_rows": 9, "num_updated_rows": 3, "num_inserted_rows": 3, "num_deleted_rows": n}

        ns["executar_merge"] = merge


def _destino(n_ok=20, n_outra=5):
    linhas = [(f"NCT{i:08d}", "type 2 diabetes", "BR", 1, date(2023, 1, 1), "f", None) for i in range(n_ok)]
    linhas += [(f"NCT9{i:07d}", "asthma", "BR", 1, date(2023, 1, 1), "f", None) for i in range(n_outra)]
    _df_paises(linhas).createOrReplaceTempView("destino_vw")


def _carregar(ns, sp, novo, vigentes):
    return ns["carregar"](sp, 5, PAISES_T, novo, vigentes, ["nct_id", "pais"], ns["COLUNAS_PAISES"], "origem_paises")


def t_carregar_ok_e_confere_apagadas():
    ns, _ = montar(dados_normais())
    g = Ganchos(ns)
    _destino()
    # o lote traz os 20 estudos na versão nova, mas o NCT00000000 passa a ter outro país: 1 sai e 1 entra
    novo = _df_paises([_linha_pais(f"NCT{i:08d}", "BR" if i else "AR", "2023-06-01") for i in range(20)])
    vig = spark.createDataFrame([(f"NCT{i:08d}", date(2023, 6, 1)) for i in range(20)], "nct_id string, data_atualizacao date")
    sp = MapaSpark(spark, {PAISES_T: "destino_vw"})
    m = _carregar(ns, sp, novo, vig)
    assert m["num_deleted_rows"] == 1 and len(g.merges) == 1 and g.merges[0] == (PAISES_T, 1), (m, g.merges)
    lote, tabela, metricas = g.registros[0]
    assert (lote, tabela) == (5, PAISES_T) and metricas["a_apagar"] == 1 and metricas["total_na_condicao"] == 20, metricas
    assert metricas["merge_apagadas"] == 1


def t_carregar_falha_se_apagou_diferente_do_previsto():
    ns, _ = montar(dados_normais())
    Ganchos(ns, apagadas=7)
    _destino()
    novo = _df_paises([_linha_pais(f"NCT{i:08d}", "BR" if i else "AR", "2023-06-01") for i in range(20)])
    vig = spark.createDataFrame([(f"NCT{i:08d}", date(2023, 6, 1)) for i in range(20)], "nct_id string, data_atualizacao date")
    try:
        _carregar(ns, MapaSpark(spark, {PAISES_T: "destino_vw"}), novo, vig)
    except ValueError as e:
        assert "apagou 7" in str(e) and "previa 1" in str(e), str(e)
        return
    raise AssertionError("não falhou")


def t_carregar_trava_antes_do_merge():
    ns, _ = montar(dados_normais())
    g = Ganchos(ns)
    _destino()
    # lote com estudos vigentes mas sem nenhum país: a troca apagaria os 20 (100%)
    vazio = _df_paises([]).filter("1 = 0")
    vig = spark.createDataFrame([(f"NCT{i:08d}", date(2023, 6, 1)) for i in range(20)], "nct_id string, data_atualizacao date")
    try:
        _carregar(ns, MapaSpark(spark, {PAISES_T: "destino_vw"}), vazio, vig)
    except ValueError as e:
        assert "20 de 20" in str(e) and "Nada foi gravado" in str(e), str(e)
        assert g.merges == [], "a trava tem que falhar antes do MERGE"
        return
    raise AssertionError("não falhou")


def _ns_lote(versoes=None):
    ns, _ = montar(dados_normais(), versoes)
    ns["SILVER_ESTUDOS"] = "pai_vw"  # o lote lê a silver.estudos da sessão do próprio lote
    chamadas = []
    ns["registrar"] = lambda sp, lote, tabela, m: chamadas.append((lote, tabela, dict(m)))
    carregadas = []
    ns["carregar"] = lambda sp, lote, tabela, novo, vig, chaves, colunas, origem: carregadas.append(
        (tabela, novo.count(), sorted(r["nct_id"] for r in vig.collect())))
    return ns, chamadas, carregadas


def t_lote_ok_chama_carregar_nas_duas_tabelas():
    ns, log, carregadas = _ns_lote()
    ns["processar_lote"](dados_normais(), 3)
    assert [c[0] for c in carregadas] == [ns["PAISES"], ns["INTERVENCOES"]], carregadas
    assert carregadas[0][2] == ["NCT00000001", "NCT00000002", "NCT00000003", "NCT00000004"]
    m = log[0][2]
    assert m["estudos_no_lote"] == 4 and m["estudos_vigentes"] == 4 and m["versoes_antigas_ignoradas"] == 0, m
    assert m["regra_F2"] == 2 and m["regra_F3"] == 2 and m["regra_F1"] == 0, m


def t_lote_ignora_versao_antiga_que_chega_atrasada():
    ns, log, carregadas = _ns_lote({"NCT00000001": "2023-09-01", "NCT00000002": "2023-01-01",
                                    "NCT00000003": "2023-01-01", "NCT00000004": "2023-01-01"})
    ns["processar_lote"](dados_normais(), 4)
    assert carregadas[0][2] == ["NCT00000002", "NCT00000003", "NCT00000004"], carregadas[0]
    assert log[0][2]["versoes_antigas_ignoradas"] == 1 and log[0][2]["estudos_vigentes"] == 3, log[0][2]


def t_lote_orfao_registra_e_falha_antes_de_carregar():
    ns, log, carregadas = _ns_lote({"NCT00000002": "2023-01-01", "NCT00000003": "2023-01-01",
                                    "NCT00000004": "2023-01-01"})
    try:
        ns["processar_lote"](dados_normais(), 4)
    except ValueError as e:
        assert "F1=1" in str(e), str(e)
    else:
        raise AssertionError("não falhou")
    assert carregadas == [], "nenhuma tabela pode ser carregada"
    assert log and log[0][2]["regra_F1"] == 1, "a violação fica no log mesmo com o lote falho"


def t_lote_vazio():
    ns, log, carregadas = _ns_lote()
    ns["processar_lote"](dados_normais().limit(0), 1)
    assert carregadas == [] and log == [(1, ns["PAISES"], {"paginas": 0})], (carregadas, log)


def _views_das_tabelas():
    spark.createDataFrame([("NCT1", "type 2 diabetes", "BR", 2), ("NCT1", "type 2 diabetes", "US", 1),
                           ("NCT2", "type 2 diabetes", "BR", 1)],
                          "nct_id string, condicao string, pais string, qtd_locais int").createOrReplaceTempView("paises_vw")
    spark.createDataFrame([("NCT1", "type 2 diabetes", "Metformin", "DRUG"), ("NCT2", "type 2 diabetes", "Dieta", "BEHAVIORAL")],
                          "nct_id string, condicao string, intervencao_nome string, intervencao_tipo string"
                          ).createOrReplaceTempView("interv_vw")
    spark.createDataFrame([("NCT1", "type 2 diabetes"), ("NCT2", "type 2 diabetes"), ("NCT3", "type 2 diabetes")],
                          "nct_id string, condicao string").createOrReplaceTempView("pai_vw")


def _log_view(ns, linhas):
    spark.createDataFrame([(e, t, l, m, v) for e, t, l, m, v in linhas],
                          "execucao string, tabela string, lote long, metrica string, valor long"
                          ).createOrReplaceTempView("log_vw")


def t_perfil_conferir_e_resumo():
    ns, _ = montar(dados_normais())
    _views_das_tabelas()
    P, I_ = ns["PAISES"], ns["INTERVENCOES"]
    _log_view(ns, [("e1", P, 0, "paginas", 2), ("e1", P, 0, "estudos_no_lote", 4), ("e1", P, 0, "estudos_vigentes", 3),
                   ("e1", P, 0, "versoes_antigas_ignoradas", 1), ("e1", P, 0, "regra_F2", 2),
                   ("e1", P, 0, "merge_afetadas", 5), ("e1", P, 0, "merge_atualizadas", 1),
                   ("e1", P, 0, "merge_inseridas", 3), ("e1", P, 0, "merge_apagadas", 1),
                   ("e1", I_, 0, "merge_afetadas", 2), ("e1", I_, 0, "merge_apagadas", 0),
                   ("e1", I_, 0, "merge_atualizadas", 0), ("e1", I_, 0, "merge_inseridas", 2),
                   ("outra", P, 0, "estudos_no_lote", 99)])
    ns["spark"] = MapaSpark(spark, {PAI_T: "pai_vw", PAISES_T: "paises_vw", INTERV_T: "interv_vw", LOG_T: "log_vw"})
    ns["EXECUCAO"] = "e1"
    saida = io.StringIO()
    with contextlib.redirect_stdout(saida):
        for i in (4, 5, 6):
            exec(compile(CS[i], f"cel{i}", "exec"), ns)
    t = saida.getvalue()
    assert "Estudos na silver.estudos: 3" in t and "estudos_paises: OK | linhas=3" in t, t[:600]
    assert "MERGE (afetadas/atualizadas/inseridas/apagadas): 5 / 1 / 3 / 1" in t, t
    assert "F2: 2 violam | destino: REMOVER" in t and "99" not in t, "só a execução atual"
    assert "Estudos com ao menos um país / sem país:         2 / 1" in t, t
    ns["EXECUCAO"] = "nenhuma"
    saida = io.StringIO()
    with contextlib.redirect_stdout(saida):
        exec(compile(CS[6], "resumo", "exec"), ns)
    assert "Nada novo na Bronze" in saida.getvalue()


def t_conferir_detecta_orfao():
    ns, _ = montar(dados_normais())
    _views_das_tabelas()
    spark.createDataFrame([("NCT1", "type 2 diabetes", "BR", 1), ("NCT7", "type 2 diabetes", "BR", 1)],
                          "nct_id string, condicao string, pais string, qtd_locais int").createOrReplaceTempView("paises_vw")
    ns["spark"] = MapaSpark(spark, {PAI_T: "pai_vw", PAISES_T: "paises_vw", INTERV_T: "interv_vw", LOG_T: "log_vw"})
    with contextlib.redirect_stdout(io.StringIO()):
        exec(compile(CS[4], "perfil", "exec"), ns)
        try:
            exec(compile(CS[5], "conferir", "exec"), ns)
        except ValueError as e:
            assert "não existem na silver.estudos" in str(e), str(e)
            return
    raise AssertionError("não falhou")


def t_coluna_condicao_nas_tabelas():
    ns, _ = montar(dados_normais())
    estudos = ns["estudos_do_lote"](spark.table("bronze_vw"))
    p = ns["montar_paises"](ns["paises_brutos"](estudos))
    i = ns["montar_intervencoes"](ns["intervencoes_brutas"](estudos))
    for df in (p, i):
        assert {r["condicao"] for r in df.collect()} == {"type 2 diabetes"}
        assert df.columns[:2] == ["nct_id", "condicao"]


def t_campos_ausentes():
    """Lote sem locais nem intervenções em nenhum estudo: tabelas vazias, sem erro."""
    p = {"file": "f1", "ing": "2026-12-07 10:00:00", "studies": [est("NCT00000009")]}
    ns, _ = montar(bronze_df([p]), {"NCT00000009": "2023-01-01"})
    estudos = ns["estudos_do_lote"](spark.table("bronze_vw"))
    assert ns["montar_paises"](ns["paises_brutos"](estudos)).count() == 0
    assert ns["montar_intervencoes"](ns["intervencoes_brutas"](estudos)).count() == 0


def t_estatico():
    fonte = "\n".join(CS)
    assert not re.search(r"(token|senha|password|api[_-]?key)\s*=", fonte, re.I)
    assert "REGRAS = {" in fonte and "NOT MATCHED BY SOURCE" not in fonte
    for trecho in ["spark.readStream.table(BRONZE)", ".foreachBatch(processar_lote)",
                   '.option("checkpointLocation", CHECKPOINT)', ".trigger(availableNow=True)"]:
        assert trecho in CS[3], trecho
    assert ".cache()" not in fonte and "spark.table(BRONZE)" not in fonte


for nome, fn in [
    ("contrato das duas tabelas: COMMENT, NOT NULL, CDF, colunas na ordem e log conferido", t_contrato),
    ("contrato diferente do existente falha", t_contrato_divergente),
    ("extração do lote: versão mais nova, países por estudo, limpeza de nomes e tipos", t_extracao),
    ("país repetido no mesmo estudo conta uma vez; versão antiga some", t_pais_dentro_do_mesmo_estudo_conta_uma_vez),
    ("versões: vigente, órfão, adiantado e versão antiga atrasada", t_comparar_versoes),
    ("regras: F2 e F3 contam, F1, F5 e F4 zerados", t_regras_ok),
    ("regras F1 e F5: órfão e pai atrasado falham antes de gravar", t_orfao_e_adiantado_falham),
    ("regra F4 detecta chave duplicada", t_f4_detecta_duplicata),
    ("MERGE: DELETE, UPDATE e INSERT por _acao, sem NOT MATCHED BY SOURCE, sintaxe aceita", t_merge_sql),
    ("origem do MERGE: troca só os estudos de versão mais nova, sem tocar em outra condição", t_montar_origem_troca_por_estudo),
    ("trava: limite de 5% e tabela vazia", t_trava),
    ("carregar: um MERGE, confere as apagadas e grava as métricas", t_carregar_ok_e_confere_apagadas),
    ("carregar falha se o MERGE apagar diferente do previsto", t_carregar_falha_se_apagou_diferente_do_previsto),
    ("carregar: a trava falha antes do MERGE", t_carregar_trava_antes_do_merge),
    ("lote: chama carregar nas duas tabelas e registra as métricas", t_lote_ok_chama_carregar_nas_duas_tabelas),
    ("lote: versão antiga que chega atrasada é ignorada", t_lote_ignora_versao_antiga_que_chega_atrasada),
    ("lote com órfão registra a violação e falha antes de carregar", t_lote_orfao_registra_e_falha_antes_de_carregar),
    ("lote vazio não carrega nada", t_lote_vazio),
    ("perfil, conferências e resumo (lido do log, só a execução atual)", t_perfil_conferir_e_resumo),
    ("conferência final detecta estudo órfão nas tabelas", t_conferir_detecta_orfao),
    ("tabelas filhas têm a coluna condicao", t_coluna_condicao_nas_tabelas),
    ("lote sem locais e intervenções gera tabelas vazias", t_campos_ausentes),
    ("sem segredos, streaming availableNow e sem reler a Bronze", t_estatico),
]:
    caso(nome, fn)

spark.stop()
print("\nFalhas:", falhas if falhas else "nenhuma")
sys.exit(1 if falhas else 0)
