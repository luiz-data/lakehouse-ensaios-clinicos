# Testes locais

Testam a lógica dos notebooks fora do Databricks, com **Spark local** e uma **API simulada**. Rodam em segundos e não precisam de conta nem de internet.

## O que cobrem
| Arquivo | O que testa |
| --- | --- |
| `test_extracao_landing.py` | Paginação, conferência contra o `totalCount`, pastas imutáveis, retry só em 429 e 5xx, modo incremental, contador de chamadas |
| `test_bronze_estudos.py` | Setup do catálogo e conferências da Bronze |
| `test_silver_estudos.py` | Contrato, tipos, datas parciais, deduplicação por versão, regras R1 a R5 |
| `test_silver_paises_intervencoes.py` | Países e intervenções, regras F1 a F4, sintaxe do `MERGE` |
| `test_gold.py` | As 10 tabelas, conferências de soma e de recontagem |

## O que **não** cobrem
O `MERGE` e o `CREATE OR REPLACE TABLE` do **Delta** não rodam aqui (precisam do Databricks). Os testes validam só a sintaxe pelo parser do Spark. Essas partes são provadas pela execução do Job no Databricks.

## Como rodar
Precisa de Python 3.10 ou mais novo e de Java 17 ou mais novo (o Spark usa Java).

```bash
pip install pyspark nbformat requests
python tests/test_extracao_landing.py
python tests/test_bronze_estudos.py
python tests/test_silver_estudos.py
python tests/test_silver_paises_intervencoes.py
python tests/test_gold.py
```

Cada script mostra `OK` ou `FALHOU` por teste e termina com `Falhas: nenhuma` quando tudo passa.
