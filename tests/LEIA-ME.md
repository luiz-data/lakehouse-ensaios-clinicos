# Testes locais

Testam a lógica dos notebooks fora do Databricks, com **Spark local** e uma **API simulada**. Rodam em segundos e não precisam de conta do Databricks. O teste de idempotência do `MERGE` usa Delta local e precisa baixar os jars do Delta (Maven) na primeira vez.

## O que cobrem
| Arquivo | O que testa |
| --- | --- |
| `test_extracao_landing.py` | Paginação, conferência contra o `totalCount`, pastas imutáveis, retry só em 429 e 5xx, modo incremental, contador de chamadas |
| `test_bronze_estudos.py` | Setup do catálogo (inclui o schema `ops` e a tabela de log) e conferências da Bronze |
| `test_silver_estudos.py` | Contrato, tipos, datas parciais, deduplicação por versão, regras R1 a R5, o fluxo de um lote (um `MERGE`, métricas no log, lote vazio, regra que falha) e o resumo lido do log |
| `test_silver_paises_intervencoes.py` | Países e intervenções, regras F1 a F5, comparação de versões com a `silver.estudos`, origem do `MERGE` (troca por estudo), trava de 5%, fluxo do lote e sintaxe do `MERGE` |
| `test_gold.py` | As 10 tabelas, conferências de soma e de recontagem |
| `test_idempotencia_merge.py` | Executa os notebooks da Silver sobre tabelas **Delta** locais, com o streaming `availableNow` e o checkpoint de verdade, em sete cenários (carga inicial, versão mais nova, mesma versão, versão antiga atrasada, estudo sem filhos, checkpoint apagado, regra que falha): repetir não altera nada ([ADR-011](../docs/adr/ADR-011-idempotencia-provada-por-teste.md) e [ADR-012](../docs/adr/ADR-012-carga-incremental-da-silver.md)) |

## O que **não** cobrem
O `CREATE OR REPLACE TABLE` da Gold e as métricas de execução do `MERGE` **no Databricks** (como `num_affected_rows`) são provados pela execução do Job. Fora o teste de idempotência, os testes validam o `MERGE` só pela sintaxe, com o parser do Spark. Sem `delta-spark` ou sem acesso ao Maven, o teste de idempotência é **pulado** (saída 0); com `EXIGIR_DELTA=1`, o pulo vira falha.

## Como rodar
Precisa de Python 3.10 ou mais novo e de Java 17 ou mais novo (o Spark usa Java).

```bash
pip install "pyspark==4.0.0" "delta-spark==4.0.0" nbformat requests
python tests/test_extracao_landing.py
python tests/test_bronze_estudos.py
python tests/test_silver_estudos.py
python tests/test_silver_paises_intervencoes.py
python tests/test_gold.py
python tests/test_idempotencia_merge.py
```

Cada script mostra `OK` ou `FALHOU` por teste e termina com `Falhas: nenhuma` quando tudo passa. Os mesmos comandos rodam a cada push no GitHub Actions (`.github/workflows/testes.yml`), com as versões acima.

Algumas linhas `FALHOU` ou `PULADO` aparecem de propósito na saída do `test_extracao_landing.py`: são os cenários de falha da extração, e o que vale é a linha final `Falhas: nenhuma`.
