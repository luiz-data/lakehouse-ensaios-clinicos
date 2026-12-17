"""Prova de idempotência do MERGE da Silver, com Delta de verdade (ADR-011).

O Job roda um MERGE por tabela. Aqui os próprios notebooks da Silver são executados célula a célula
sobre tabelas Delta locais, e a mesma carga é repetida: a repetição tem que alterar 0 linhas.

Cenários:
  A. primeira carga, e repetição da mesma carga
  B. chega uma versão mais nova de um estudo (muda o patrocinador, um país e uma intervenção), e repetição
  C. a mesma versão é extraída de novo (como na margem de 1 dia da extração incremental)

Precisa de Java 17+ e do pacote delta-spark. O Spark baixa os jars do Delta do Maven na primeira vez.
Sem delta-spark ou sem rede para o Maven, o teste é PULADO (saída 0), exceto se EXIGIR_DELTA=1
(é o que o GitHub Actions usa: lá, pular seria esconder um problema).

    pip install "pyspark==4.0.0" "delta-spark==4.0.0" nbformat
    python tests/test_idempotencia_merge.py
"""
import contextlib
import copy
import io
import json
import os
import sys
import tempfile
import types
from pathlib import Path

import nbformat

NOTEBOOKS = Path(__file__).resolve().parent.parent / "notebooks"
EXIGIR_DELTA = os.environ.get("EXIGIR_DELTA") == "1"


def celulas(nome):
    nb = nbformat.read(str(NOTEBOOKS / nome), as_version=4)
    return [c.source for c in nb.cells if c.cell_type == "code"]


CS_E = celulas("03_silver_estudos.ipynb")
# 0 params, 1 contrato, 2 funcoes, 3 ler, 4 perfil, 5 dedup, 6 regras, 7 merge, 8 conferir, 9 resumo
CS_F = celulas("03_silver_estudos_paises_intervencoes.ipynb")
# 0 params, 1 contrato, 2 funcoes, 3 ler, 4 perfil, 5 regras, 6 merge paises, 7 merge interv., 8 conferir, 9 resumo
assert len(CS_E) == 10 and len(CS_F) == 10, (len(CS_E), len(CS_F))


def sem_delta(motivo):
    if EXIGIR_DELTA:
        print("FALHOU: Delta indisponível e EXIGIR_DELTA=1 ->", motivo)
        sys.exit(1)
    print("PULADO: Delta indisponível ->", motivo)
    print("Para rodar: pip install delta-spark e acesso ao Maven. No GitHub Actions este teste roda sempre.")
    sys.exit(0)


def criar_spark():
    try:
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession
    except ImportError as e:
        sem_delta(f"pacote ausente ({e})")
    pasta = tempfile.mkdtemp(prefix="warehouse_idempotencia_")
    builder = (
        SparkSession.builder.master("local[2]").appName("idempotencia_merge")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", pasta)
        .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")  # sem isto o Spark usa o nome da máquina e, no GitHub, a conexão é recusada
    )
    try:
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
        spark.range(1).write.format("delta").save(os.path.join(pasta, "sonda"))  # força baixar e carregar os jars
    except Exception as e:  # noqa: BLE001
        sem_delta(repr(e)[:300])
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ------------------------------------------------------------------ dados de exemplo
def est(nct, atualizacao="2023-05-01", sponsor="Acme", paises=("Brasil",), intervencoes=(("Drug A", "DRUG"),)):
    return {
        "protocolSection": {
            "identificationModule": {"nctId": nct, "briefTitle": f"Estudo {nct}"},
            "statusModule": {
                "overallStatus": "COMPLETED",
                "startDateStruct": {"date": "2022-01-15", "type": "ACTUAL"},
                "primaryCompletionDateStruct": {"date": "2023-01-15", "type": "ESTIMATED"},
                "studyFirstPostDateStruct": {"date": "2022-02-01", "type": "ACTUAL"},
                "lastUpdatePostDateStruct": {"date": atualizacao, "type": "ACTUAL"},
            },
            "designModule": {"studyType": "INTERVENTIONAL", "phases": ["PHASE2"],
                             "enrollmentInfo": {"count": 100, "type": "ACTUAL"}},
            "sponsorCollaboratorsModule": {"leadSponsor": {"name": sponsor, "class": "INDUSTRY"}},
            "contactsLocationsModule": {"locations": [{"country": p} for p in paises]},
            "armsInterventionsModule": {"interventions": [{"name": n, "type": t} for n, t in intervencoes]},
        },
        "hasResults": True,
    }


def criar_bronze(spark, paginas, nome="bronze_t"):
    from pyspark.sql import functions as F
    linhas = [json.dumps({
        "condicao": "type 2 diabetes", "ano": 2022, "extraido_em": "2026-12-07",
        "_ingested_at": p["ingested"], "_source_file": p["file"],
        "totalCount": len(p["studies"]), "studies": p["studies"],
    }) for p in paginas]
    df = spark.read.json(spark.sparkContext.parallelize(linhas))
    df.withColumn("_ingested_at", F.col("_ingested_at").cast("timestamp")).createOrReplaceTempView(nome)


PAGINA_1 = {"file": "f1", "ingested": "2026-12-07 10:00:00", "studies": [
    est("NCT00000001", paises=("Brasil", "Chile"), intervencoes=(("Drug A", "DRUG"), ("Placebo", "DRUG"))),
    est("NCT00000002", paises=("Brasil",), intervencoes=(("Drug B", "DRUG"),)),
    est("NCT00000003", paises=("Peru",), intervencoes=(("Dieta", "BEHAVIORAL"),)),
]}
# B: o estudo 1 volta mais novo, com outro patrocinador, sem o Chile (e com a Argentina) e sem o Placebo
PAGINA_B = {"file": "f2", "ingested": "2026-12-08 10:00:00", "studies": [
    est("NCT00000001", atualizacao="2023-09-01", sponsor="Nova", paises=("Brasil", "Argentina"),
        intervencoes=(("Drug A", "DRUG"),)),
]}
# C: o estudo 2 é extraído de novo, na mesma versão
PAGINA_C = {"file": "f3", "ingested": "2026-12-09 10:00:00", "studies": [
    est("NCT00000002", paises=("Brasil",), intervencoes=(("Drug B", "DRUG"),)),
]}


# ------------------------------------------------------------------ execução dos notebooks
def silenciar(fn, *a, **k):
    with contextlib.redirect_stdout(io.StringIO()):
        return fn(*a, **k)


def novo_ns(spark):
    dbutils = types.SimpleNamespace(widgets=types.SimpleNamespace(
        text=lambda *a, **k: None, get=lambda k: "type 2 diabetes"))
    return {"dbutils": dbutils, "spark": spark, "__name__": "teste_idempotencia"}


def adaptar(codigo, trocas):
    """Troca os nomes do Unity Catalog por nomes de um nível (o Spark local não tem catálogos).
    Falha se o notebook mudar e o trecho não existir mais, para o teste não passar sem testar."""
    for antigo, novo in trocas.items():
        assert antigo in codigo, f"trecho não encontrado no notebook: {antigo}"
        codigo = codigo.replace(antigo, novo)
    return codigo


def rodar(cs, indices, ns):
    for i in indices:
        silenciar(exec, compile(cs[i], f"celula_{i}", "exec"), ns)


def montar_estudos(spark):
    ns = novo_ns(spark)
    cs = list(CS_E)
    cs[0] = adaptar(cs[0], {'BRONZE = f"{CATALOGO}.bronze.estudos_{SLUG}"': 'BRONZE = "bronze_t"',
                            'SILVER = f"{CATALOGO}.silver.estudos"': 'SILVER = "silver_estudos_t"'})
    rodar(cs, [0, 1, 2], ns)
    return ns


def passada_estudos(ns):
    rodar(CS_E, range(3, 10), ns)
    return ns["merge"]


def montar_filhas(spark):
    ns = novo_ns(spark)
    cs = list(CS_F)
    cs[0] = adaptar(cs[0], {
        'BRONZE = f"{CATALOGO}.bronze.estudos_{SLUG}"': 'BRONZE = "bronze_t"',
        'SILVER_ESTUDOS = f"{CATALOGO}.silver.estudos"': 'SILVER_ESTUDOS = "silver_estudos_t"',
        'PAISES = f"{CATALOGO}.silver.estudos_paises"': 'PAISES = "silver_paises_t"',
        'INTERVENCOES = f"{CATALOGO}.silver.estudos_intervencoes"': 'INTERVENCOES = "silver_intervencoes_t"',
        "LIMITE_APAGAR = 0.05": "LIMITE_APAGAR = 0.5",  # a trava de 5% é testada em test_silver_paises_intervencoes.py
    })
    rodar(cs, [0, 1, 2], ns)
    return ns


def passada_filhas(ns):
    rodar(CS_F, range(3, 10), ns)
    return ns["merge_p"], ns["merge_i"]


# ------------------------------------------------------------------ verificações
def zero(m, onde):
    assert m["num_affected_rows"] == 0, f"{onde}: a repetição alterou {m} (esperado: 0 linhas)"


def conjunto(spark, tabela, colunas):
    return {tuple(r[c] for c in colunas) for r in spark.table(tabela).collect()}


def principal():
    spark = criar_spark()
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
            print("ERRO  ", nome, "->", repr(e)[:500])

    estudos, filhas = montar_estudos(spark), None

    def a_primeira_carga_e_repeticao():
        nonlocal filhas
        criar_bronze(spark, [copy.deepcopy(PAGINA_1)])
        m = passada_estudos(estudos)
        assert m["num_inserted_rows"] == 3 and m["num_updated_rows"] == 0, m
        zero(passada_estudos(estudos), "silver.estudos")
        filhas = montar_filhas(spark)
        mp, mi = passada_filhas(filhas)
        assert mp["num_inserted_rows"] == 4 and mi["num_inserted_rows"] == 4, (mp, mi)
        mp, mi = passada_filhas(filhas)
        zero(mp, "silver.estudos_paises")
        zero(mi, "silver.estudos_intervencoes")

    def b_versao_mais_nova_e_repeticao():
        criar_bronze(spark, [copy.deepcopy(PAGINA_1), copy.deepcopy(PAGINA_B)])
        m = passada_estudos(estudos)
        assert m["num_updated_rows"] == 1 and m["num_inserted_rows"] == 0, m
        assert spark.table("silver_estudos_t").filter("nct_id = 'NCT00000001'").collect()[0][
            "patrocinador_nome"] == "Nova"
        zero(passada_estudos(estudos), "silver.estudos")
        passada_filhas(filhas)
        assert conjunto(spark, "silver_paises_t", ["nct_id", "pais"]) == {
            ("NCT00000001", "Brasil"), ("NCT00000001", "Argentina"), ("NCT00000002", "Brasil"),
            ("NCT00000003", "Peru")}, "o Chile devia ter saído e a Argentina entrado"
        assert conjunto(spark, "silver_intervencoes_t", ["nct_id", "intervencao_nome"]) == {
            ("NCT00000001", "Drug A"), ("NCT00000002", "Drug B"), ("NCT00000003", "Dieta")
        }, "o Placebo devia ter saído"
        mp, mi = passada_filhas(filhas)
        zero(mp, "silver.estudos_paises")
        zero(mi, "silver.estudos_intervencoes")

    def c_mesma_versao_extraida_de_novo():
        criar_bronze(spark, [copy.deepcopy(PAGINA_1), copy.deepcopy(PAGINA_B), copy.deepcopy(PAGINA_C)])
        zero(passada_estudos(estudos), "silver.estudos")
        mp, mi = passada_filhas(filhas)
        zero(mp, "silver.estudos_paises")
        zero(mi, "silver.estudos_intervencoes")

    for nome, fn in [
        ("A. primeira carga e repetição da mesma carga alteram 0 linhas", a_primeira_carga_e_repeticao),
        ("B. versão mais nova atualiza e remove o que saiu; a repetição altera 0", b_versao_mais_nova_e_repeticao),
        ("C. a mesma versão extraída de novo altera 0 linhas", c_mesma_versao_extraida_de_novo),
    ]:
        caso(nome, fn)
        if falhas:
            break  # os cenários dependem do estado dos anteriores

    spark.stop()
    print("\nFalhas:", falhas if falhas else "nenhuma")
    sys.exit(1 if falhas else 0)


if __name__ == "__main__":
    principal()
