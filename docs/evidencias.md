# Evidências da execução

| Verificação | Resultado |
| --- | --- |
| Extração contra a API | Cada ano conferido com o `totalCount`; carga inicial de 3.758 estudos e, depois da extração incremental, 3.759 (18 alterados: 17 atualizados e 1 inserido) |
| Filtro incremental na API real | 639 estudos de 2022 sem o filtro de atualização, 7 com ele |
| Custo do incremental | 6 chamadas e 0,57 MB para os 6 anos; no run seguinte, 1 chamada e 0 MB (os anos já extraídos no dia foram pulados) |
| Bronze | 11 arquivos na landing e 11 na Bronze; 3.776 registros (3.759 estudos + 17 versões antigas dos estudos atualizados); `Confere: True` |
| Silver | 3.759 estudos, unicidade `nct_id` confirmada, `MERGE` 1 e 2 alterando 0 no run sem novidade |
| Idempotência (histórico da entrega) | Carga incremental: `MERGE` 1 atualizou 17 e inseriu 1; `MERGE` 2 alterou 0. No Job, segunda execução com `MERGE` em 0. Depois da entrega, o segundo `MERGE` saiu do Job e a prova passou para `tests/test_idempotencia_merge.py` ([ADR-011](adr/ADR-011-idempotencia-provada-por-teste.md)) |
| Silver filhas | 4.761 países e 6.467 intervenções; 3.503 estudos com país e 256 sem; 3.501 com intervenção e 258 sem |
| Gold | 10 de 10 tabelas; soma de `qtd_estudos` igual ao total da Silver (3.759) nas 8 primeiras, e conferência própria nas Q9 e Q10 |
| Job | Três execuções verdes, 6 de 6 tarefas em cada, serverless (5m 2s, 4m 1s e 5m 3s). As duas primeiras foram iniciadas pela tela (**Run now**) e a terceira pela CLI, com `databricks bundle run`, que terminou em `TERMINATED SUCCESS` |

## Verificação de segredos

Varredura feita em 10/12/2026 em **todos os 14 commits** do repositório, nos arquivos atuais e nas saídas dos notebooks:

| Verificação | Resultado |
| --- | --- |
| Padrões de token conhecidos (Databricks, GitHub, AWS, Google, Slack, chaves privadas, JWT) | Nenhum |
| Atribuições de `api_key`, `secret`, `password`, `token` | Só `nextPageToken` (cursor de paginação da API, não é credencial) |
| Arquivos sensíveis versionados (`.env`, `.pem`, `.databrickscfg`) | Nenhum |
| Endereço do workspace e caminhos de usuário no repositório e no histórico | Nenhum |
| Saídas salvas nos notebooks | 0 nos 6 notebooks |

A API do ClinicalTrials.gov é pública e não usa chave. A autenticação do Databricks fica no perfil da CLI (`~/.databrickscfg`), fora do repositório.

---
Voltar ao [README](../README.md)
