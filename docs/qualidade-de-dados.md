# Qualidade de dados

Cada regra é medida **em cada lote** que a Silver lê da Bronze, e a contagem fica no log `ops.silver_lotes` (o resumo do notebook mostra a soma da execução). "Falha o lote" quer dizer que nada daquele lote é gravado, o checkpoint não avança e o Job falha ([ADR-012](adr/ADR-012-carga-incremental-da-silver.md)).

| Regra | O que verifica | Destino | Violações na fatia real |
| --- | --- | --- | --- |
| R1 | `nct_id` nulo ou fora do padrão `NCT` + 8 dígitos | **Falha o lote** | 0 |
| R2 | `data_atualizacao` ausente ou ilegível | **Falha o lote** | 0 |
| R5 | Ano da partição diferente do ano da primeira publicação | **Falha o lote** | 0 |
| R3 | Participantes negativos | **Marca** a linha (`dq_participantes_invalido`) | 0 |
| R4 | Início depois da conclusão primária | **Marca** a linha (`dq_datas_incoerentes`) | 0 |
| F1 | Estudo do lote que não existe na `silver.estudos` (órfão) | **Falha o lote** | 0 |
| F5 | Estudo do lote com versão mais nova que a da `silver.estudos` (ordem das tarefas quebrada) | **Falha o lote** | 0 |
| F2 | Local sem país | **Remove** a linha filha | 0 |
| F3 | Intervenção sem nome | **Remove** a linha filha | 0 |
| F4 | Linhas a mais que a chave da tabela filha | **Falha o lote** | 0 |

As regras R3, R4, F2 e F3 não encontraram casos na fatia real; foram exercitadas com **dados sintéticos** nos testes (`tests/`), para provar que funcionam quando o problema aparece.

**Trava de exclusão:** o `MERGE` das tabelas filhas apaga as linhas que a versão nova de um estudo do lote não tem mais (país ou intervenção que saiu). Se o lote apagaria mais de **5%** das linhas da condição, o lote falha **antes** de gravar. Na entrega original (leitura da Bronze inteira) a trava foi provada com uma linha falsa: 4.762 linhas, o `MERGE` apagou 1 e a tabela voltou a 4.761. O desenho atual é coberto pelos testes (`tests/test_silver_paises_intervencoes.py` e o cenário B do teste Delta).

**Reconciliação com a Bronze (sob demanda).** O Job não relê a Bronze, então a conferência "Silver igual à Bronze" saiu dele. Para fazê-la quando quiser, no SQL Editor (lê a Bronze inteira, use com moderação):

```sql
SELECT (SELECT COUNT(DISTINCT s.protocolSection.identificationModule.nctId)
        FROM (SELECT explode(studies) AS s FROM ensaios_clinicos.bronze.estudos_type_2_diabetes)) AS estudos_na_bronze,
       (SELECT COUNT(*) FROM ensaios_clinicos.silver.estudos) AS estudos_na_silver;
```

---
Voltar ao [README](../README.md) · Decisões: [ADR-005](adr/ADR-005-silver.md) e [ADR-007](adr/ADR-007-silver-paises-intervencoes.md)
