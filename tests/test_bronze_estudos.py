"""Testes locais: setup com spark/dbutils simulados e conferências da Bronze com Spark local.
O Auto Loader (cloudFiles) só existe no Databricks e NÃO é testado aqui."""
import ast
import json
import shutil
import sys
from pathlib import Path as _P

NOTEBOOKS = _P(__file__).resolve().parent.parent / "notebooks"
import types
from pathlib import Path

import nbformat
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F

SETUP = str(NOTEBOOKS / "00_setup.ipynb")
BRONZE = str(NOTEBOOKS / "02_bronze_estudos.ipynb")
TMP = Path("/tmp/teste_bronze")
LANDING_REAL = "/Volumes/ensaios_clinicos/landing/landing"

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
        print("ERRO  ", nome, "->", repr(e))


def celulas(caminho):
    nb = nbformat.read(caminho, as_version=4)
    return [c.source for c in nb.cells if c.cell_type == "code"]


# ------------------------------------------------------------------ setup
class FakeSpark:
    def __init__(self, faltando_volume=None):
        self.sqls = []
        self.faltando_volume = faltando_volume

    def sql(self, q):
        self.sqls.append(q)
        outer = self

        class Res:
            def collect(self_inner):
                if q.startswith("SHOW SCHEMAS"):
                    return [Row(databaseName=n) for n in ["default", "landing", "bronze", "silver", "gold", "ops"]]
                if q.startswith("SHOW VOLUMES"):
                    esquema = q.split(".")[-1]
                    todos = {"landing": ["landing"], "bronze": ["checkpoints"]}.get(esquema, [])
                    todos = [v for v in todos if v != outer.faltando_volume]
                    return [Row(volume_name=v) for v in todos]
                return []

        return Res()


def rodar_setup(spark):
    fs_chamadas = []
    dbutils = types.SimpleNamespace(fs=types.SimpleNamespace(ls=lambda p: fs_chamadas.append(p) or []))
    ns = {"spark": spark, "dbutils": dbutils}
    cs = celulas(SETUP)
    for c in cs:
        ast.parse(c)
    exec(compile("\n\n".join(cs), "setup", "exec"), ns)
    return fs_chamadas


def t_setup_ok():
    sp = FakeSpark()
    ls = rodar_setup(sp)
    sqls = "\n".join(sp.sqls)
    for esperado in [
        "CREATE CATALOG IF NOT EXISTS ensaios_clinicos",
        "CREATE SCHEMA IF NOT EXISTS ensaios_clinicos.bronze",
        "CREATE VOLUME IF NOT EXISTS ensaios_clinicos.landing.landing",
        "CREATE VOLUME IF NOT EXISTS ensaios_clinicos.bronze.checkpoints",
        "COMMENT ON VOLUME ensaios_clinicos.bronze.checkpoints IS",
        "CREATE SCHEMA IF NOT EXISTS ensaios_clinicos.ops",
        "CREATE TABLE IF NOT EXISTS ensaios_clinicos.ops.silver_lotes",
        "DESCRIBE TABLE ensaios_clinicos.ops.silver_lotes",
    ]:
        assert esperado in sqls, esperado
    ddl = [q for q in sp.sqls if "CREATE TABLE IF NOT EXISTS" in q][0]
    corpo = ddl.split("(\n", 1)[1].split("\n)\nUSING", 1)[0]
    colunas = [ln.split()[0] for ln in corpo.splitlines() if ln.strip()]
    assert colunas == ["registrado_em", "execucao", "notebook", "condicao", "lote", "tabela", "metrica", "valor"], colunas
    for ln in corpo.splitlines():
        assert "COMMENT '" in ln, ln
    assert ls == ["/Volumes/ensaios_clinicos/landing/landing", "/Volumes/ensaios_clinicos/bronze/checkpoints"], ls


def t_setup_volume_ausente():
    try:
        rodar_setup(FakeSpark(faltando_volume="checkpoints"))
    except ValueError as e:
        assert "checkpoints" in str(e)
        return
    raise AssertionError("não falhou")


# ----------------------------------------------------------------- bronze
def montar_landing(raiz, spec):
    """spec: {(ano, extraido_em): [lista de listas de nctIds por página]}"""
    for (ano, ext), paginas in spec.items():
        pasta = raiz / "condicao=type_2_diabetes" / f"ano={ano}" / f"extraido_em={ext}"
        pasta.mkdir(parents=True, exist_ok=True)
        for i, ids in enumerate(paginas, start=1):
            corpo = {"totalCount": sum(len(p) for p in paginas),
                     "studies": [{"protocolSection": {"identificationModule": {"nctId": n}}} for n in ids]}
            (pasta / f"pagina_{i:04d}.json").write_text(json.dumps(corpo))


def ns_bronze(raiz, condicao="type 2 diabetes"):
    """Executa só as células puras (params, landing) e a de funções."""
    cs = celulas(BRONZE)
    for c in cs:
        ast.parse(c)
    widgets = {"condicao": condicao}
    dbutils = types.SimpleNamespace(
        widgets=types.SimpleNamespace(text=lambda *a, **k: None, get=lambda k: widgets[k])
    )
    ns = {"dbutils": dbutils, "spark": None, "__name__": "teste"}
    selecionadas = [cs[0], cs[1], cs[4]]  # params, landing, funções (índices do código)
    fonte = "\n\n".join(selecionadas).replace(LANDING_REAL, str(raiz))
    # cs[0]=params, cs[1]=landing, cs[4]=funcoes: confere que são as esperadas
    assert "dbutils.widgets.text" in cs[0] and "def estudos_na_landing" in cs[1] and "def conferir_bronze" in cs[4]
    exec(compile(fonte, "bronze", "exec"), ns)
    return ns


def spark_local():
    return (SparkSession.builder.master("local[1]").appName("teste")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
            .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())


def t_params_e_landing():
    shutil.rmtree(TMP, ignore_errors=True)
    raiz = TMP / "landing"
    montar_landing(raiz, {("2022", "2026-12-07"): [["NCT1", "NCT2"], ["NCT3"]], ("2023", "2026-12-07"): [["NCT4"]]})
    ns = ns_bronze(raiz)
    assert ns["SLUG"] == "type_2_diabetes"
    assert ns["TABELA"] == "ensaios_clinicos.bronze.estudos_type_2_diabetes"
    assert ns["CHECKPOINT"].endswith("/estudos_type_2_diabetes/checkpoint")
    assert ns["SCHEMA_LOC"].endswith("/estudos_type_2_diabetes/schema")
    assert ns["CHECKPOINT"] != ns["SCHEMA_LOC"]
    assert ns["ARQUIVOS_LANDING"] == 3
    assert ns["LANDING"] == {("2022", "2026-12-07"): 3, ("2023", "2026-12-07"): 1}, ns["LANDING"]


def t_landing_vazia():
    shutil.rmtree(TMP, ignore_errors=True)
    (TMP / "landing").mkdir(parents=True)
    try:
        ns_bronze(TMP / "landing")
    except FileNotFoundError as e:
        assert "notebook 01" in str(e)
        return
    raise AssertionError("não falhou")


def t_widget_invalido():
    shutil.rmtree(TMP, ignore_errors=True)
    for cond in ["  ", "!!!"]:
        try:
            ns_bronze(TMP / "landing", condicao=cond)
        except ValueError:
            continue
        raise AssertionError(f"aceitou {cond!r}")


def df_batch(spark, raiz):
    """Lê a landing em batch, com descoberta de partição (ano, extraido_em), como a Bronze teria."""
    return (spark.read.option("multiLine", "true")
            .json(str(raiz / "condicao=type_2_diabetes")))


def t_conferencias(spark):
    shutil.rmtree(TMP, ignore_errors=True)
    raiz = TMP / "landing"
    spec = {
        ("2022", "2026-12-07"): [["NCT1", "NCT2"], ["NCT3"]],
        ("2022", "2026-12-20"): [["NCT1", "NCT2", "NCT3"]],  # mesma coisa, outra extração: NÃO é duplicata
        ("2023", "2026-12-07"): [["NCT4"]],
    }
    montar_landing(raiz, spec)
    ns = ns_bronze(raiz)
    df = df_batch(spark, raiz)
    assert {"ano", "extraido_em", "studies"} <= set(df.columns), df.columns
    ok = ns["conferir_bronze"](df, ns["LANDING"])
    assert ok == {("2022", "2026-12-07"): 3, ("2022", "2026-12-20"): 3, ("2023", "2026-12-07"): 1}, ok

    # 1) Bronze sem um arquivo da landing
    try:
        ns["conferir_bronze"](df.filter("ano != 2023"), ns["LANDING"])
        raise AssertionError("não detectou estudos faltando")
    except ValueError as e:
        assert "divergentes" in str(e) and "2023" in str(e), e

    # 2) _rescued_data preenchido
    com_resgate = df.withColumn("_rescued_data", F.when(F.col("ano") == 2023, F.lit('{"x":1}')))
    try:
        ns["conferir_bronze"](com_resgate, ns["LANDING"])
        raise AssertionError("não detectou _rescued_data")
    except ValueError as e:
        assert "_rescued_data" in str(e), e

    # 3) nctId repetido na mesma extração
    shutil.rmtree(TMP, ignore_errors=True)
    montar_landing(raiz, {("2022", "2026-12-07"): [["NCT1", "NCT2"], ["NCT2"]]})
    ns = ns_bronze(raiz)
    try:
        ns["conferir_bronze"](df_batch(spark, raiz), ns["LANDING"])
        raise AssertionError("não detectou nctId repetido")
    except ValueError as e:
        assert "repetido" in str(e), e


def t_cells_sintaxe():
    for caminho in (SETUP, BRONZE):
        for c in celulas(caminho):
            ast.parse(c)
    # o notebook da Bronze usa as opções do Auto Loader decididas
    fonte = "\n".join(celulas(BRONZE))
    for opcao in ['"cloudFiles.format", "json"', "cloudFiles.schemaLocation", "cloudFiles.inferColumnTypes",
                  '"cloudFiles.partitionColumns", "ano,extraido_em"', '"multiLine", "true"',
                  "trigger(availableNow=True)", "checkpointLocation", ".toTable(TABELA)", "_metadata.file_path"]:
        assert opcao in fonte, opcao


caso("sintaxe e opções do Auto Loader presentes", t_cells_sintaxe)
caso("setup cria schemas e os 2 volumes, com COMMENT", t_setup_ok)
caso("setup falha se faltar o volume checkpoints", t_setup_volume_ausente)
caso("parâmetros, nomes derivados e contagem da landing", t_params_e_landing)
caso("landing vazia falha pedindo o notebook 01", t_landing_vazia)
caso("widget inválido falha", t_widget_invalido)

spark = spark_local()
spark.sparkContext.setLogLevel("ERROR")
caso("conferências da Bronze (Spark local)", lambda: t_conferencias(spark))
spark.stop()

shutil.rmtree(TMP, ignore_errors=True)
print("\nFalhas:", falhas if falhas else "nenhuma")
sys.exit(1 if falhas else 0)
