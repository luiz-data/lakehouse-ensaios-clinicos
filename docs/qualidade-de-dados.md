# Qualidade de dados

Cada regra mostra no notebook a contagem de violações e o que acontece com elas.

| Regra | O que verifica | Destino | Violações na fatia real |
| --- | --- | --- | --- |
| R1 | `nct_id` nulo ou fora do padrão `NCT` + 8 dígitos | **Falha o Job** | 0 |
| R2 | `data_atualizacao` ausente ou ilegível | **Falha o Job** | 0 |
| R5 | Ano da partição diferente do ano da primeira publicação | **Falha o Job** | 0 |
| R3 | Participantes negativos | **Marca** a linha (`dq_participantes_invalido`) | 0 |
| R4 | Início depois da conclusão primária | **Marca** a linha (`dq_datas_incoerentes`) | 0 |
| F1 | País ou intervenção de estudo que não existe na `silver.estudos` (órfão) | **Falha o Job** | 0 |
| F2 | Local sem país | **Remove** a linha filha | 0 |
| F3 | Intervenção sem nome | **Remove** a linha filha | 0 |
| F4 | Linhas a mais que a chave da tabela filha | **Falha o Job** | 0 |

As regras R3, R4, F2 e F3 não encontraram casos na fatia real; foram exercitadas com **dados sintéticos** nos testes (`tests/`), para provar que funcionam quando o problema aparece.

**Trava de exclusão:** o `MERGE` das tabelas filhas apaga linhas que sumiram da origem, mas só dentro da própria condição e, se a exclusão passar de **5%** da tabela, o notebook falha **antes** de gravar. Foi provada com uma linha falsa: 4.762 linhas, o `MERGE` apagou 1, o segundo `MERGE` alterou 0 e a tabela voltou a 4.761.

---
Voltar ao [README](../README.md) · Decisões: [ADR-005](adr/ADR-005-silver.md) e [ADR-007](adr/ADR-007-silver-paises-intervencoes.md)
