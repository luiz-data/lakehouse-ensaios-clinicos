# ADR-006 — Gold: um notebook, tabelas por pergunta e conferência de soma

**Status:** aceito (Etapa 5, passo 1) · **Data:** 08/12/2026

## Contexto
Dez perguntas de negócio. Oito saem só de `silver.estudos`. As outras duas (países e intervenções) precisam de tabelas filhas na Silver, que ainda não existem.

## Decisões

| Item | Decisão |
|---|---|
| Notebook | Um só, `04_gold.ipynb`, com uma seção por pergunta. As Q9 e Q10 entram nele depois que a Silver ganhar as tabelas filhas |
| Origem | Só `ensaios_clinicos.silver.estudos`. A Gold nunca lê a Bronze |
| Publicação | `CREATE OR REPLACE TABLE ... AS SELECT`, então reexecutar dá o mesmo resultado |
| Documentação | `COMMENT` na tabela e em cada coluna; o notebook falha se faltar ou sobrar comentário |
| Conferência | A soma de `qtd_estudos` de cada tabela tem que ser igual ao total de estudos da Silver. Conferências extras por tabela (ex.: com resultados não pode passar do total) |
| Falha | O notebook para na primeira falha; as tabelas seguintes não são criadas e o Job fica vermelho |
| Fase `NA` | O valor `NA` da API (fase não aplicável: comportamento, dispositivo, procedimento) vira `NAO_APLICAVEL` na Gold. A Silver mantém `NA` como veio. Assim não se confunde com fase ausente. Na fatia: 1873 `NA` e 767 nulos (766 observacionais + 1 intervencional) |
| Nulos | Fase nula vira `NAO_INFORMADA`, patrocinador nulo vira `NAO_INFORMADO`, para a soma bater |
| Top 10 patrocinadores | Os 10 maiores (empate por nome) mais a linha `DEMAIS PATROCINADORES`, para a soma bater |
| R3 e R4 | Estudos marcados entram nas contagens, mas não entram em mediana, média nem totais de participantes e duração |
| Duração (Q7) | Em meses, só com as duas datas completas (sem `*_parcial`) e sem marca R4. A conclusão primária pode ser estimada pelo patrocinador, e isso está no comentário da tabela |
| Mediana | `percentile(..., 0.5)` exato, pois o volume é pequeno |

## Limitações
- Reflete o status no momento da última extração; não guarda histórico de mudanças de status.
- `grupo_status` agrupa os status da API em quatro grupos; um status novo cai em `OUTRO` até ser classificado.
- Q9 e Q10 dependem das tabelas filhas da Silver (próximo passo).
- Os `SELECT` foram validados localmente com dados simulados. O `CREATE OR REPLACE TABLE` com Delta e os `COMMENT` rodam só no Databricks.
