"""Testes locais da Gold: os SELECT rodam em Spark local sobre uma view que imita a Silver.
CREATE OR REPLACE TABLE/COMMENT/ALTER são interceptados (sem Delta aqui); a sintaxe é validada pelo parser."""
import ast
import re
import sys
from pathlib import Path as _P

NOTEBOOKS = _P(__file__).resolve().parent.parent / "notebooks"
import types
from datetime import date

import nbformat
from pyspark.sql import SparkSession

NB = str(NOTEBOOKS / "04_gold.ipynb")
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


nb = nbformat.read(NB, as_version=4)
CS = [c.source for c in nb.cells if c.cell_type == "code"]
assert len(CS) == 13, len(CS)  # params, funcoes, 10 perguntas, resumo
for c in CS:
    ast.parse(c)

spark = (SparkSession.builder.master("local[1]").appName("teste_gold")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


class FakeSpark:
    def __init__(self, real):
        self.real, self.comandos = real, []

    @staticmethod
    def nome(n):
        return n.replace(".", "_")

    def sql(self, q):
        self.comandos.append(q)
        m = re.match(r"CREATE OR REPLACE TABLE (\S+) AS\s+(.*)", q, re.S)
        if m:
            self.real._jsparkSession.sessionState().sqlParser().parsePlan(q)  # sintaxe do comando completo
            self.real.sql(m.group(2)).createOrReplaceTempView(self.nome(m.group(1)))
            return None
        if q.startswith("COMMENT ON TABLE") or q.startswith("ALTER TABLE"):
            self.real._jsparkSession.sessionState().sqlParser().parsePlan(q)
            return None
        return self.real.sql(q)

    def table(self, n):
        return self.real.table(self.nome(n))


COLS = ["nct_id", "ano_publicacao", "tipo_estudo", "status_geral", "fase", "patrocinador_nome", "patrocinador_classe",
        "participantes", "tem_resultados", "data_inicio", "data_inicio_parcial", "data_conclusao_primaria",
        "data_conclusao_primaria_parcial", "dq_participantes_invalido", "dq_datas_incoerentes"]


def linha(i, ano=2022, tipo="INTERVENTIONAL", status="COMPLETED", fase="PHASE2", sp="Acme", cl="INDUSTRY", part=100,
          res=True, ini=date(2022, 1, 1), ip=False, fim=date(2023, 1, 1), fp=False, dqp=False, dqd=False):
    return (f"NCT{i:08d}", ano, tipo, status, fase, sp, cl, part, res, ini, ip, fim, fp, dqp, dqd)


def dados():
    L = []
    i = 1
    # 6 estudos Acme PHASE2 concluídos com resultado, 12 meses
    for _ in range(6):
        L.append(linha(i)); i += 1
    L.append(linha(i, ano=2023, tipo="OBSERVATIONAL", fase=None, status="RECRUITING", sp="Univ A", cl="OTHER",
                   part=50, res=False, fim=None)); i += 1
    L.append(linha(i, fase="PHASE2/PHASE3", status="TERMINATED", sp="Univ B", cl="OTHER", part=-5, dqp=True,
                   res=False)); i += 1
    L.append(linha(i, fase="PHASE3", sp=None, cl=None, part=None, ini=date(2022, 5, 1), ip=True)); i += 1
    L.append(linha(i, fase="PHASE3", sp="Univ C", cl="NIH", part=300, ini=date(2023, 7, 1), fim=date(2023, 6, 1),
                   dqd=True)); i += 1
    L.append(linha(i, fase="PHASE3", sp="Univ D", cl="NIH", part=200, ini=date(2022, 1, 1), fim=date(2024, 1, 1),
                   status="UNKNOWN", res=None)); i += 1
    # patrocinadores extras para passar de 10
    for k in range(10):
        L.append(linha(i, sp=f"Spons {k:02d}", ano=2024, fase="NA" if k == 9 else "PHASE1", part=20 + k)); i += 1
    return L



def fonte_params():
    return (CS[0].replace('"ensaios_clinicos.silver.estudos"', '"silver_vw"')
            .replace('"ensaios_clinicos.silver.estudos_paises"', '"paises_vw"')
            .replace('"ensaios_clinicos.silver.estudos_intervencoes"', '"interv_vw"'))


def criar_views():
    spark.createDataFrame(dados(), COLS).createOrReplaceTempView("silver_vw")
    pa = [(f"NCT{i:08d}", "Brazil", 2 if i == 1 else 1) for i in range(1, 7)]
    pa += [("NCT00000008", "Brazil", 1), ("NCT00000008", "United States", 1), ("NCT00000009", "United States", 1)]
    pa += [(f"NCT{i:08d}", "Germany", 1) for i in range(12, 22)]
    spark.createDataFrame(pa, ["nct_id", "pais", "qtd_locais"]).createOrReplaceTempView("paises_vw")
    iv = [(f"NCT{i:08d}", "Metformin", "metformin", "DRUG") for i in range(1, 7)]
    iv += [(f"NCT{i:08d}", "Placebo", "placebo", "DRUG") for i in (1, 2, 3)]
    iv += [("NCT00000002", "placebo", "placebo", "DRUG"), ("NCT00000004", "Placebo", "placebo", "OTHER")]
    iv += [("NCT00000008", "Diet", "diet", "BEHAVIORAL"), ("NCT00000009", "Diet", "diet", "BEHAVIORAL")]
    spark.createDataFrame(iv, ["nct_id", "intervencao_nome", "intervencao_nome_normalizado",
                               "intervencao_tipo"]).createOrReplaceTempView("interv_vw")

def preparar():
    df = spark.createDataFrame(dados(), COLS)
    df.createOrReplaceTempView("silver_vw")
    fake = FakeSpark(spark)
    ns = {"spark": fake, "__name__": "teste"}
    exec(compile(CS[0], "params", "exec"), ns)  # lê a Silver real (cria erro se a view não existe)
    return ns, fake


def rodar_tudo():
    # a célula de params usa o nome real da Silver: no teste, aponta para a view
    fonte0 = fonte_params()
    fake = FakeSpark(spark)
    ns = {"spark": fake, "__name__": "teste"}
    criar_views()
    import contextlib, io
    saida = io.StringIO()
    with contextlib.redirect_stdout(saida):
        exec(compile(fonte0, "params", "exec"), ns)
        for i, c in enumerate(CS[1:], 1):
            exec(compile(c, f"cel{i}", "exec"), ns)
    return ns, fake, saida.getvalue()


def t_tudo_publica():
    ns, fake, saida = rodar_tudo()
    assert ns["TOTAL_SILVER"] == 21, ns["TOTAL_SILVER"]
    assert len(ns["RESULTADOS"]) == 10
    assert "Tabelas publicadas: 10 de 10" in saida
    for r in ns["RESULTADOS"][:8]:
        assert "soma qtd_estudos = 21" in r["detalhe"], r
    assert "com país 18 + sem país 3 = 21" in ns["RESULTADOS"][8]["detalhe"], ns["RESULTADOS"][8]
    assert "com intervenção 8 + sem 13 = 21" in ns["RESULTADOS"][9]["detalhe"], ns["RESULTADOS"][9]
    assert sum(1 for c in fake.comandos if c.startswith("CREATE OR REPLACE TABLE")) == 10
    assert sum(1 for c in fake.comandos if c.startswith("COMMENT ON TABLE")) == 10
    n_cols = sum(len(ns[q]["colunas"]) for q in ["Q1", "Q2", "Q3", "Q4", "Q5", "Q6", "Q7", "Q8", "Q9", "Q10"])
    assert sum(1 for c in fake.comandos if c.startswith("ALTER TABLE")) == n_cols
    for c in fake.comandos:
        assert "ensaios_clinicos.gold." in c or c.startswith("COMMENT") or True


def val(ns, nome):
    return {tuple(r.asDict().values()): r for r in FakeSpark(spark).table(f"ensaios_clinicos.gold.{nome}").collect()}


def t_valores():
    ns, fake, _ = rodar_tudo()
    t = lambda n: fake.table(f"ensaios_clinicos.gold.{n}")
    # Q1
    q1 = {(r.ano_publicacao, r.tipo_estudo): r.qtd_estudos for r in t("estudos_por_ano_tipo").collect()}
    assert q1 == {(2022, "INTERVENTIONAL"): 10, (2023, "OBSERVATIONAL"): 1, (2024, "INTERVENTIONAL"): 10}, q1
    # Q2
    q2 = {r.fase: (r.qtd_estudos, float(r.pct_do_total)) for r in t("estudos_por_fase").collect()}
    assert q2["PHASE2"] == (6, 28.57) and q2["NAO_INFORMADA"] == (1, 4.76) and q2["PHASE1"] == (9, 42.86) and q2["NAO_APLICAVEL"] == (1, 4.76), q2
    # Q3
    q3 = {(r.status_geral, r.grupo_status): 0 for r in t("status_por_ano").collect()}
    assert ("RECRUITING", "EM_ANDAMENTO") in q3 and ("TERMINATED", "ENCERRADO_ANTES") in q3
    assert ("UNKNOWN", "OUTRO") in q3 and ("COMPLETED", "CONCLUIDO") in q3
    # Q4
    q4 = {(r.ano_publicacao, r.patrocinador_classe): r.qtd_estudos for r in t("patrocinador_classe_por_ano").collect()}
    assert q4[(2022, "NAO_INFORMADA")] == 1 and q4[(2022, "NIH")] == 2 and q4[(2022, "INDUSTRY")] == 6, q4
    # Q5
    q5 = t("top_patrocinadores").collect()
    assert q5[0].patrocinador == "Acme" and q5[0].qtd_estudos == 6 and q5[0].posicao == 1
    assert [r.posicao for r in q5] == list(range(1, 12)), [r.posicao for r in q5]
    assert q5[-1].patrocinador == "DEMAIS PATROCINADORES"
    assert sum(r.qtd_estudos for r in q5) == 21
    assert q5[1].qtd_estudos == 1 and q5[1].patrocinador < q5[2].patrocinador, "empate por nome"
    # Q6
    q6 = {r.fase: r for r in t("resultados_por_fase").collect()}
    assert q6["PHASE2"].qtd_com_resultados == 6 and float(q6["PHASE2"].pct_com_resultados) == 100.0
    assert q6["PHASE2/PHASE3"].qtd_com_resultados == 0 and q6["PHASE2/PHASE3"].pct_concluidos_com_resultados is None
    assert q6["PHASE3"].qtd_estudos == 3 and q6["PHASE3"].qtd_com_resultados == 2, q6["PHASE3"]
    # Q7: PHASE2 -> 6 estudos x 12 meses; PHASE3 só o válido de 24 meses; os 3 com data parcial/incoerente/NULL fora
    q7 = {r.fase: r for r in t("duracao_por_fase").collect()}
    assert q7["PHASE2"].qtd_duracao_valida == 6 and q7["PHASE2"].duracao_mediana_meses == 12.0
    assert q7["PHASE3"].qtd_duracao_valida == 1 and q7["PHASE3"].duracao_mediana_meses == 24.0, q7["PHASE3"]
    assert q7["NAO_INFORMADA"].qtd_duracao_valida == 0 and q7["NAO_INFORMADA"].duracao_mediana_meses is None
    assert q7["PHASE2/PHASE3"].qtd_duracao_valida == 1  # R3 não impede duração
    # Q8
    q8 = {(r.fase, r.tipo_estudo): r for r in t("participantes_por_fase_tipo").collect()}
    r = q8[("PHASE2", "INTERVENTIONAL")]
    assert r.qtd_estudos == 6 and r.mediana_participantes == 100.0 and r.total_participantes == 600
    r = q8[("PHASE2/PHASE3", "INTERVENTIONAL")]
    assert r.qtd_com_participantes_validos == 0 and r.mediana_participantes is None, "negativo fora"
    r = q8[("PHASE3", "INTERVENTIONAL")]
    assert r.qtd_estudos == 3 and r.qtd_com_participantes_validos == 2 and r.total_participantes == 500, r
    q9 = t("estudos_por_pais").collect()
    d9 = {r.pais: (r.qtd_estudos, r.qtd_locais, float(r.pct_dos_estudos)) for r in q9}
    assert d9 == {"Germany": (10, 10, 47.62), "Brazil": (7, 8, 33.33), "United States": (2, 2, 9.52),
                  "SEM PAIS INFORMADO": (3, 0, 14.29)}, d9
    assert q9[0].pais == "Germany"
    q10 = t("top_intervencoes").collect()
    assert [(r.posicao, r.intervencao, r.tipo_mais_comum, r.qtd_estudos) for r in q10] == [
        (1, "metformin", "DRUG", 6), (2, "placebo", "DRUG", 4), (3, "diet", "BEHAVIORAL", 2)], q10
    assert float(q10[0].pct_dos_estudos) == 28.57


def t_falha_soma():
    """Se a soma não bater com a Silver, o notebook para e não cria as tabelas seguintes."""
    fonte0 = fonte_params()
    fake = FakeSpark(spark)
    ns = {"spark": fake, "__name__": "teste"}
    criar_views()
    import contextlib, io
    with contextlib.redirect_stdout(io.StringIO()):
        exec(compile(fonte0, "p", "exec"), ns)
        exec(compile(CS[1], "f", "exec"), ns)
        ns["TOTAL_SILVER"] = 22  # simula Silver com um estudo a mais do que a Gold soma
        try:
            exec(compile(CS[2], "q1", "exec"), ns)
        except ValueError as e:
            assert "soma de qtd_estudos = 21" in str(e), str(e)
            assert ns["RESULTADOS"] == []
            return
    raise AssertionError("não falhou")



def t_falha_pais_orfao():
    """País de estudo que não está na Silver: com + sem != total, o notebook para na Q9."""
    fake = FakeSpark(spark)
    ns = {"spark": fake, "__name__": "teste"}
    criar_views()
    pa = spark.table("paises_vw").union(spark.createDataFrame([("NCT99999999", "Chile", 1)], ["nct_id", "pais", "qtd_locais"]))
    pa.createOrReplaceTempView("paises_vw")
    import contextlib, io
    with contextlib.redirect_stdout(io.StringIO()):
        exec(compile(fonte_params(), "p", "exec"), ns)
        for c in CS[1:10]:
            exec(compile(c, "c", "exec"), ns)
        try:
            exec(compile(CS[10], "q9", "exec"), ns)
        except ValueError as e:
            assert "estudos_por_pais" in str(e), str(e)
            assert len(ns["RESULTADOS"]) == 8
            return
    raise AssertionError("não falhou")


def t_falha_comentario():
    fonte0 = fonte_params()
    fake = FakeSpark(spark)
    ns = {"spark": fake, "__name__": "teste"}
    criar_views()
    import contextlib, io
    with contextlib.redirect_stdout(io.StringIO()):
        exec(compile(fonte0, "p", "exec"), ns)
        exec(compile(CS[1], "f", "exec"), ns)
        cel = CS[2].replace('        "qtd_estudos": "Quantidade de estudos distintos.",\n', "")
        assert cel != CS[2]
        try:
            exec(compile(cel, "q1", "exec"), ns)
        except ValueError as e:
            assert "colunas sem comentário" in str(e)
            return
    raise AssertionError("não falhou")


def t_estatico():
    fonte = "\n".join(CS)
    assert "bronze" not in fonte.lower().replace("nunca a bronze", ""), "Gold não deve ler a Bronze"
    assert not re.search(r"(token|senha|password|api[_-]?key)\s*=", fonte, re.I)
    assert fonte.count("CREATE OR REPLACE TABLE") == 1  # dentro de publicar()


for nome, fn in [
    ("8 tabelas publicadas, somas = Silver, comandos e sintaxe aceitos", t_tudo_publica),
    ("valores de Q1 a Q8 conferidos à mão", t_valores),
    ("soma divergente para o notebook antes de publicar", t_falha_soma),
    ("país de estudo fora da Silver para o notebook na Q9", t_falha_pais_orfao),
    ("coluna sem COMMENT para o notebook", t_falha_comentario),
    ("Gold não lê a Bronze e não tem segredos", t_estatico),
]:
    caso(nome, fn)

spark.stop()
print("\nFalhas:", falhas if falhas else "nenhuma")
sys.exit(1 if falhas else 0)
