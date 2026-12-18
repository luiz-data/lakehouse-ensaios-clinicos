# ADR-005 — Silver: contrato, grão, chave, versão e qualidade

**Status:** aceito (Etapa 4) · **Data:** 07/12/2026

## Contexto
A Bronze guarda o JSON da API como veio, com uma linha por página e os estudos dentro de um array. A Silver precisa de uma tabela tipada, com grão definido e segura para reprocessar.

## Decisões

| Item | Decisão |
|---|---|
| Tabela | `ensaios_clinicos.silver.estudos`, criada com `CREATE TABLE IF NOT EXISTS` explícito e `COMMENT` em cada coluna (26 colunas) |
| Grão | 1 linha por estudo (`nct_id`) |
| Chave | `nct_id`. Limitação: se outras condições forem carregadas, um estudo que apareça em duas condições ficaria com uma só linha (a `condicao` da versão mais nova). Hoje há uma condição, então a chave basta |
| Versão | `data_atualizacao` (DATE, vem de `lastUpdatePostDate`). O MERGE só atualiza quando `s.data_atualizacao > t.data_atualizacao` |
| Desempate na deduplicação | versão mais nova; depois `_bronze_ingested_at` mais recente; depois `_source_file` |
| Escopo | só o que a Silver precisa para as perguntas: identificação, status, desenho, patrocinador, datas e flags de qualidade. `resultsSection`, `documentSection` e `annotationSection` ficam fora (volumosas, não respondem as perguntas). Contagens: carga inicial com 3758 linhas na Bronze → 3758 estudos na Silver (2992 INTERVENTIONAL e 766 OBSERVATIONAL, sem filtro). Após a carga incremental: 3776 registros na Bronze (3759 estudos + 17 versões antigas) → 3759 estudos na Silver (2993 INTERVENTIONAL e 766 OBSERVATIONAL) |
| Datas parciais (`AAAA-MM`) | viram o dia 1 do mês e a coluna `*_parcial` fica `true`. Qualquer outra forma vira nulo |
| Fase | `fases` (array) é mantida; `fase` é um valor único combinado (ex.: `PHASE2/PHASE3`), nulo se vazio. Assim as somas da Gold batem com a Silver |
| Tabela com Change Data Feed | ligado, para auditar o que o MERGE alterou |

## Regras de qualidade

| Regra | O que verifica | Destino |
|---|---|---|
| R1 | `nct_id` nulo ou fora do padrão `NCT` + 8 dígitos | **Falha o Job** antes do MERGE |
| R2 | `data_atualizacao` nula ou ilegível (sem versão não há MERGE seguro) | **Falha o Job** |
| R5 | data de primeira publicação fora do ano da fatia ou nula | **Falha o Job** |
| R3 | `participantes` negativo (nulo é só informativo) | **Marca** em `dq_participantes_invalido`; a linha entra na Silver |
| R4 | conclusão primária anterior ao início | **Marca** em `dq_datas_incoerentes`; a linha entra na Silver |

Cada regra mostra a contagem de linhas violadoras no notebook. Nada é gravado se uma regra de falha disparar.

**Por que falhar e não quarentenar R1, R2 e R5:** sem chave, sem versão ou fora da fatia, a linha não é confiável nem para ser comparada no MERGE. Falhar o Job deixa o problema visível. A quarentena em tabela separada seria o próximo passo se esses casos aparecessem com frequência.

**Por que só marcar R3 e R4:** o dado existe e é útil, mas o valor é suspeito. A Gold decide se filtra.

## Idempotência
O Job roda **um** `MERGE` por lote (e, sem dado novo na Bronze, nenhum). A prova de que repetir a mesma carga altera 0 linhas fica fora do Job, em `tests/test_idempotencia_merge.py` ([ADR-011](ADR-011-idempotencia-provada-por-teste.md)). Na entrega original o `MERGE` rodava duas vezes no notebook; essa verificação foi movida para o teste. Se a métrica `num_affected_rows` não vier, o notebook lê o `DESCRIBE HISTORY`.

## Limitações conhecidas
- A versão é só uma data. Se a API alterar um estudo duas vezes no mesmo dia, a segunda alteração não entra. Evolução possível: comparar também um hash das colunas.
- A leitura da Bronze é incremental desde a etapa 1b: streaming `availableNow` com checkpoint, e as regras R1 a R5 são medidas em cada lote ([ADR-012](ADR-012-carga-incremental-da-silver.md)). A entrega original lia a Bronze inteira a cada execução.
- O `MERGE` é provado com Delta local no GitHub Actions ([ADR-011](ADR-011-idempotencia-provada-por-teste.md) e [ADR-012](ADR-012-carga-incremental-da-silver.md)); a execução no Databricks é provada pelo Job.
