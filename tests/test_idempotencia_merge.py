"""Prova da carga incremental e da idempotência da Silver, com Delta de verdade (ADR-011 e ADR-012).

Os próprios notebooks da Silver são executados célula a célula sobre tabelas Delta locais, e o streaming
`availableNow` com checkpoint roda de verdade: lê só o que a Bronze recebeu desde a execução anterior.

Cenários (cada um depende do estado do anterior):
  A. primeira carga; repetir sem dado novo não escreve nada
  B. chega uma versão mais nova de um estudo (outro patrocinador, um país e uma intervenção saem, um país entra)
  C. a mesma versão é extraída de novo (como na margem de 1 dia da extração incremental): 0 alterações
  D. uma versão antiga chega atrasada: é ignorada
  E. o estudo perde todos os países e intervenções: as linhas dele são apagadas
  F. o checkpoint é apagado e tudo é reprocessado: 0 alterações (a idempotência é a rede de segurança)
  G. um lote viola uma regra de FALHAR: a carga falha, a Silver não muda e a violação fica no log

Precisa de Java 17+ e do pacote delta-spark. O Spark baixa os jars do Delta do Maven na primeira vez.
Sem delta-spark ou sem rede para o Maven, o teste é PULADO (saída 0), exceto se EXIGIR_DELTA=1
(é o que o GitHub Actions usa: lá, pular seria esconder um problema).

    pip install "pyspark==4.0.0" "delta-spark==4.0.0" nbformat
    python tests/test_idempotencia_merge.py
"""
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import types
import uuid
from pathlib import Path

import nbformat

NOTEBOOKS = Path(__file__).resolve().parent.parent / "notebooks"
EXIGIR_DELTA = os.environ.get("EXIGIR_DELTA") == "1"
TMP = tempfile.mkdtemp(prefix="idempotencia_")


def celulas(nome):
    nb = nbformat.read(str(NOTEBOOKS / nome), as_version=4)
    return [c.source for c in nb.cells if c.cell_type == "code"]


CS_SETUP = celulas("00_setup.ipynb")
CS_E = celulas("03_silver_estudos.ipynb")
# 0 params, 1 contrato, 2 funcoes, 3 streaming, 4 perfil, 5 conferir, 6 resumo
CS_F = celulas("03_silver_estudos_paises_intervencoes.ipynb")
# 0 params, 1 contrato, 2 funcoes, 3 streaming, 4 perfil, 5 conferir, 6 resumo
assert len(CS_E) == 7 and len(CS_F) == 7, (len(CS_E), len(CS_F))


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
    pasta = os.path.join(TMP, "warehouse")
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
        spark.range(1).write.format("delta").save(os.path.join(TMP, "sonda"))  # força baixar e carregar os jars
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
# D: uma versão ANTIGA do estudo 1 chega atrasada (a Bronze guarda tudo na ordem de chegada)
PAGINA_D = {"file": "f4", "ingested": "2026-12-10 10:00:00", "studies": [
    est("NCT00000001", atualizacao="2023-02-01", sponsor="Antigo", paises=("Peru",), intervencoes=(("Velho", "DRUG"),)),
]}
# E: o estudo 3 volta mais novo e sem nenhum país nem intervenção
PAGINA_E = {"file": "f5", "ingested": "2026-12-11 10:00:00", "studies": [
    est("NCT00000003", atualizacao="2023-10-01", paises=(), intervencoes=()),
]}
# G: um estudo com identificador inválido (R1 falha a carga)
PAGINA_G = {"file": "f6", "ingested": "2026-12-12 10:00:00", "studies": [est("BAD1")]}


def acrescentar_na_bronze(spark, pagina):
    """Acrescenta uma página na Bronze (tabela Delta de verdade, só de acréscimo, como a do Auto Loader)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType
    linha = json.dumps({
        "condicao": "type 2 diabetes", "ano": 2022, "extraido_em": "2026-12-07",
        "_ingested_at": pagina["ingested"], "_source_file": pagina["file"],
        "totalCount": len(pagina["studies"]), "studies": pagina["studies"],
    })
    rdd = spark.sparkContext.parallelize([linha])
    if spark.catalog.tableExists("bronze_t"):  # schema da Bronze: evita inferir array vazio como string
        atual = spark.table("bronze_t").schema
        schema = StructType([StructField(f.name, StringType() if f.name == "_ingested_at" else f.dataType)
                             for f in atual.fields])
        df = spark.read.schema(schema).json(rdd)
    else:
        df = spark.read.json(rdd)
    (df.withColumn("_ingested_at", F.col("_ingested_at").cast("timestamp"))
       .write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("bronze_t"))


# ------------------------------------------------------------------ execução dos notebooks
def silenciar(fn, *a, **k):
    with contextlib.redirect_stdout(io.StringIO()):
        return fn(*a, **k)


def novo_ns(spark):
    dbutils = types.SimpleNamespace(widgets=types.SimpleNamespace(
        text=lambda *a, **k: None, get=lambda k: "type 2 diabetes"))
    return {"dbutils": dbutils, "spark": spark, "__name__": "teste_idempotencia"}


def adaptar(codigo, trocas):
    """Troca os nomes do Unity Catalog e do volume por nomes locais (o Spark local não tem catálogos nem volumes).
    Falha se o notebook mudar e o trecho não existir mais, para o teste não passar sem testar."""
    for antigo, novo in trocas.items():
        assert antigo in codigo, f"trecho não encontrado no notebook: {antigo}"
        codigo = codigo.replace(antigo, novo)
    return codigo


def rodar(cs, indices, ns):
    for i in indices:
        silenciar(exec, compile(cs[i], f"celula_{i}", "exec"), ns)


def criar_log(spark):
    """Cria a tabela de log com o DDL do próprio 00_setup."""
    ns = {}
    codigo = adaptar(CS_SETUP[0], {'LOG_SILVER = f"{CATALOGO}.ops.silver_lotes"': 'LOG_SILVER = "ops_log_t"'})
    exec(compile(codigo, "setup_celula_0", "exec"), ns)
    spark.sql(ns["DDL_LOG_SILVER"])


def montar_estudos(spark):
    ns = novo_ns(spark)
    cs = list(CS_E)
    cs[0] = adaptar(cs[0], {
        'BRONZE = f"{CATALOGO}.bronze.estudos_{SLUG}"': 'BRONZE = "bronze_t"',
        'SILVER = f"{CATALOGO}.silver.estudos"': 'SILVER = "silver_estudos_t"',
        'LOG = f"{CATALOGO}.ops.silver_lotes"': 'LOG = "ops_log_t"',
        'CHECKPOINT = f"/Volumes/{CATALOGO}/bronze/checkpoints/silver_estudos_{SLUG}"':
            f'CHECKPOINT = "{TMP}/checkpoint_estudos"',
    })
    rodar(cs, [0, 1, 2], ns)
    return ns


def montar_filhas(spark):
    ns = novo_ns(spark)
    cs = list(CS_F)
    cs[0] = adaptar(cs[0], {
        'BRONZE = f"{CATALOGO}.bronze.estudos_{SLUG}"': 'BRONZE = "bronze_t"',
        'SILVER_ESTUDOS = f"{CATALOGO}.silver.estudos"': 'SILVER_ESTUDOS = "silver_estudos_t"',
        'PAISES = f"{CATALOGO}.silver.estudos_paises"': 'PAISES = "silver_paises_t"',
        'INTERVENCOES = f"{CATALOGO}.silver.estudos_intervencoes"': 'INTERVENCOES = "silver_intervencoes_t"',
        'LOG = f"{CATALOGO}.ops.silver_lotes"': 'LOG = "ops_log_t"',
        'CHECKPOINT = f"/Volumes/{CATALOGO}/bronze/checkpoints/silver_filhas_{SLUG}"':
            f'CHECKPOINT = "{TMP}/checkpoint_filhas"',
        "LIMITE_APAGAR = 0.05": "LIMITE_APAGAR = 0.5",  # a trava de 5% é testada em test_silver_paises_intervencoes.py
    })
    rodar(cs, [0, 1, 2], ns)
    return ns


def passada(cs, ns):
    """Uma execução do notebook: nova execução no log e streaming (lê só o que é novo desde a última)."""
    ns["EXECUCAO"] = str(uuid.uuid4())
    rodar(cs, [3], ns)


def metricas(spark, ns, tabela=None):
    """Soma das métricas que os lotes desta execução gravaram no log."""
    from pyspark.sql import functions as F
    log = spark.table("ops_log_t").filter(F.col("execucao") == ns["EXECUCAO"])
    if tabela:
        log = log.filter(F.col("tabela") == tabela)
    return {r["metrica"]: int(r["total"]) for r in log.groupBy("metrica").agg(F.sum("valor").alias("total")).collect()}


def versoes(spark, tabela):
    return spark.sql(f"DESCRIBE HISTORY {tabela}").count()


def linhas_da_silver(spark):
    """Linhas inteiras da silver.estudos, comparáveis (repr, porque há colunas de lista)."""
    return {repr(tuple(r)) for r in spark.table("silver_estudos_t").collect()}


def conjunto(spark, tabela, colunas):
    return {tuple(r[c] for c in colunas) for r in spark.table(tabela).collect()}


def principal():
    spark = criar_spark()
    criar_log(spark)
    falhas = []
    estado = {}

    def caso(nome, fn):
        try:
            fn()
            print("OK    ", nome)
        except AssertionError as e:
            falhas.append(nome)
            print("FALHOU", nome, "->", e)
        except Exception as e:  # noqa: BLE001
            falhas.append(nome)
            print("ERRO  ", nome, "->", repr(e)[:600])

    def paises():
        return conjunto(spark, "silver_paises_t", ["nct_id", "pais"])

    def intervencoes():
        return conjunto(spark, "silver_intervencoes_t", ["nct_id", "intervencao_nome"])

    def tudo_sem_mudanca(*ms):
        for m in ms:
            assert m.get("merge_afetadas", 0) == 0, m

    def a_primeira_carga_e_repeticao():
        acrescentar_na_bronze(spark, PAGINA_1)
        e = estado["e"] = montar_estudos(spark)
        passada(CS_E, e)
        m = metricas(spark, e)
        assert m["estudos_no_lote"] == 3 and m["merge_inseridas"] == 3 and m["merge_atualizadas"] == 0, m
        assert m["regra_R1"] == 0 and m["regra_R2"] == 0 and m["regra_R5"] == 0, m
        rodar(CS_E, [4, 5, 6], e)  # perfil, conferências e resumo funcionam em tabelas Delta de verdade
        antes = versoes(spark, "silver_estudos_t")
        passada(CS_E, e)  # nada novo na Bronze
        assert metricas(spark, e).get("linhas_lidas", 0) == 0, "não pode ler nada"
        assert versoes(spark, "silver_estudos_t") == antes, "repetir sem dado novo não pode gravar versão nova"

        f = estado["f"] = montar_filhas(spark)
        passada(CS_F, f)
        mp, mi = metricas(spark, f, "silver_paises_t"), metricas(spark, f, "silver_intervencoes_t")
        assert mp["merge_inseridas"] == 4 and mp["merge_apagadas"] == 0, mp
        assert mi["merge_inseridas"] == 4 and mi["merge_apagadas"] == 0, mi
        rodar(CS_F, [4, 5, 6], f)
        antes_p, antes_i = versoes(spark, "silver_paises_t"), versoes(spark, "silver_intervencoes_t")
        passada(CS_F, f)
        assert versoes(spark, "silver_paises_t") == antes_p and versoes(spark, "silver_intervencoes_t") == antes_i

    def b_versao_mais_nova():
        e, f = estado["e"], estado["f"]
        acrescentar_na_bronze(spark, PAGINA_B)
        passada(CS_E, e)
        m = metricas(spark, e)
        assert m["merge_atualizadas"] == 1 and m["merge_inseridas"] == 0, m
        assert m["linhas_lidas"] == 1, "só a página nova pode ser lida"
        assert spark.table("silver_estudos_t").filter("nct_id = 'NCT00000001'").collect()[0][
            "patrocinador_nome"] == "Nova"
        passada(CS_F, f)
        mp, mi = metricas(spark, f, "silver_paises_t"), metricas(spark, f, "silver_intervencoes_t")
        assert mp["merge_apagadas"] == 1 and mp["merge_inseridas"] == 1, mp
        assert mi["merge_apagadas"] == 1 and mi["merge_inseridas"] == 0, mi
        assert paises() == {("NCT00000001", "Brasil"), ("NCT00000001", "Argentina"), ("NCT00000002", "Brasil"),
                            ("NCT00000003", "Peru")}, "o Chile devia ter saído e a Argentina entrado"
        assert intervencoes() == {("NCT00000001", "Drug A"), ("NCT00000002", "Drug B"), ("NCT00000003", "Dieta")
                                  }, "o Placebo devia ter saído"
        antes = versoes(spark, "silver_paises_t")
        passada(CS_F, f)
        assert versoes(spark, "silver_paises_t") == antes, "repetir não pode gravar nada"

    def c_mesma_versao_extraida_de_novo():
        e, f = estado["e"], estado["f"]
        acrescentar_na_bronze(spark, PAGINA_C)
        passada(CS_E, e)
        m = metricas(spark, e)
        assert m["linhas_lidas"] == 1, m
        tudo_sem_mudanca(m)
        antes = (paises(), intervencoes())
        passada(CS_F, f)
        tudo_sem_mudanca(metricas(spark, f, "silver_paises_t"), metricas(spark, f, "silver_intervencoes_t"))
        assert (paises(), intervencoes()) == antes

    def d_versao_antiga_atrasada():
        e, f = estado["e"], estado["f"]
        acrescentar_na_bronze(spark, PAGINA_D)
        passada(CS_E, e)
        tudo_sem_mudanca(metricas(spark, e))
        assert spark.table("silver_estudos_t").filter("nct_id = 'NCT00000001'").collect()[0][
            "patrocinador_nome"] == "Nova", "a versão antiga não pode voltar"
        antes = (paises(), intervencoes())
        passada(CS_F, f)
        m = metricas(spark, f, "silver_paises_t")
        assert m["versoes_antigas_ignoradas"] == 1, m
        tudo_sem_mudanca(m, metricas(spark, f, "silver_intervencoes_t"))
        assert (paises(), intervencoes()) == antes, "o Peru e o Velho da versão antiga não podem entrar"

    def e_estudo_perde_todos_os_filhos():
        e, f = estado["e"], estado["f"]
        acrescentar_na_bronze(spark, PAGINA_E)
        passada(CS_E, e)
        assert metricas(spark, e)["merge_atualizadas"] == 1
        passada(CS_F, f)
        assert paises() == {("NCT00000001", "Brasil"), ("NCT00000001", "Argentina"), ("NCT00000002", "Brasil")}
        assert intervencoes() == {("NCT00000001", "Drug A"), ("NCT00000002", "Drug B")}
        antes = versoes(spark, "silver_paises_t")
        passada(CS_F, f)
        assert versoes(spark, "silver_paises_t") == antes

    def f_checkpoint_apagado_reprocessa_tudo_sem_alterar():
        e, f = estado["e"], estado["f"]
        silver_antes = linhas_da_silver(spark)
        antes = (paises(), intervencoes())
        shutil.rmtree(f"{TMP}/checkpoint_estudos")
        shutil.rmtree(f"{TMP}/checkpoint_filhas")
        passada(CS_E, e)
        m = metricas(spark, e)
        assert m["paginas"] == 5, f"devia reler as 5 páginas da Bronze: {m}"
        tudo_sem_mudanca(m)
        passada(CS_F, f)
        tudo_sem_mudanca(metricas(spark, f, "silver_paises_t"), metricas(spark, f, "silver_intervencoes_t"))
        assert linhas_da_silver(spark) == silver_antes
        assert (paises(), intervencoes()) == antes

    def g_regra_de_falhar_derruba_a_carga():
        e = estado["e"]
        acrescentar_na_bronze(spark, PAGINA_G)
        silver_antes = linhas_da_silver(spark)
        try:
            passada(CS_E, e)
        except Exception as erro:  # noqa: BLE001
            assert "R1" in str(erro) or "Qualidade" in str(erro), str(erro)[:500]
        else:
            raise AssertionError("a carga devia falhar com o identificador inválido")
        assert linhas_da_silver(spark) == silver_antes, "a Silver não pode mudar"
        assert metricas(spark, e)["regra_R1"] == 1, "a violação tem que ficar no log mesmo com o lote falho"

    for nome, fn in [
        ("A. primeira carga; repetir sem dado novo não lê nem grava nada", a_primeira_carga_e_repeticao),
        ("B. versão mais nova: lê só a página nova, troca os filhos e a repetição não grava", b_versao_mais_nova),
        ("C. a mesma versão extraída de novo altera 0 linhas", c_mesma_versao_extraida_de_novo),
        ("D. versão antiga que chega atrasada é ignorada", d_versao_antiga_atrasada),
        ("E. estudo sem países nem intervenções apaga as linhas dele", e_estudo_perde_todos_os_filhos),
        ("F. checkpoint apagado: reprocessa tudo e altera 0 linhas", f_checkpoint_apagado_reprocessa_tudo_sem_alterar),
        ("G. regra de FALHAR derruba a carga, a Silver não muda e o log guarda a violação", g_regra_de_falhar_derruba_a_carga),
    ]:
        caso(nome, fn)
        if falhas:
            break  # os cenários dependem do estado dos anteriores

    spark.stop()
    shutil.rmtree(TMP, ignore_errors=True)
    print("\nFalhas:", falhas if falhas else "nenhuma")
    sys.exit(1 if falhas else 0)


if __name__ == "__main__":
    principal()
