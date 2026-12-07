# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 - Setup do ambiente
# MAGIC
# MAGIC **Por que existe:** registra em código o catálogo, os schemas e o volume do projeto, para o ambiente ser reproduzível a partir do repositório.
# MAGIC **O que faz:** cria o que faltar (`IF NOT EXISTS`), aplica `COMMENT` em cada objeto e confere se tudo existe.
# MAGIC **Idempotente:** rodar de novo não altera nada que já esteja certo.
# MAGIC **Não faz:** não grava dados e não usa segredos.
# MAGIC **Decisões:** ver `docs/adr/ADR-002-estrutura-do-catalogo.md`.

# COMMAND ----------

CATALOGO = "ensaios_clinicos"
SCHEMAS = {
    "landing": "Volume com os arquivos brutos recebidos da API, sem transformação",
    "bronze": "Ingestão com transformação mínima e colunas de auditoria",
    "silver": "Dados tipados, deduplicados e com contrato",
    "gold": "Tabelas que respondem às perguntas de negócio",
}
VOLUME = "landing"  # fica no schema landing: /Volumes/ensaios_clinicos/landing/landing

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"COMMENT ON CATALOG {CATALOGO} IS 'Projeto final: estudos clínicos do ClinicalTrials.gov (API v2)'")

for schema, descricao in SCHEMAS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema}")
    spark.sql(f"COMMENT ON SCHEMA {CATALOGO}.{schema} IS '{descricao}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.landing.{VOLUME}")
spark.sql(f"COMMENT ON VOLUME {CATALOGO}.landing.{VOLUME} IS 'Respostas da API em JSON, organizadas em pastas por condição e ano'")

# COMMAND ----------

# Conferência: falha de verdade se algo estiver faltando
existentes = {r[0] for r in spark.sql(f"SHOW SCHEMAS IN {CATALOGO}").collect()}
faltando = set(SCHEMAS) - existentes
if faltando:
    raise ValueError(f"Schemas ausentes: {sorted(faltando)}")

volumes = {r["volume_name"] for r in spark.sql(f"SHOW VOLUMES IN {CATALOGO}.landing").collect()}
if VOLUME not in volumes:
    raise ValueError(f"Volume ausente: {CATALOGO}.landing.{VOLUME}")

caminho = f"/Volumes/{CATALOGO}/landing/{VOLUME}"
dbutils.fs.ls(caminho)  # erro aqui = volume sem acesso
print("OK. Catálogo:", CATALOGO)
print("Schemas:", sorted(SCHEMAS))
print("Volume:", caminho)