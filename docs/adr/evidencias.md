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
| Carga incremental da Silver (etapa 1b) | O teste com Delta de verdade passou no GitHub Actions (commit `444674c`, 7 cenários: carga inicial, versão mais nova, mesma versão, versão antiga atrasada, estudo sem filhos, checkpoint apagado e regra que falha). Repetir sem dado novo não grava versão nova nas tabelas, e reprocessar tudo com o checkpoint apagado altera 0 linhas ([ADR-012](adr/ADR-012-carga-incremental-da-silver.md)) |
| Gold | 10 de 10 tabelas; soma de `qtd_estudos` igual ao total da Silver (3.759) nas 8 primeiras, e conferência própria nas Q9 e Q10 |
| Job | Três execuções verdes, 6 de 6 tarefas em cada, serverless (5m 2s, 4m 1s e 5m 3s). As duas primeiras foram iniciadas pela tela (**Run now**) e a terceira pela CLI, com `databricks bundle run`, que terminou em `TERMINATED SUCCESS` |

## Job com a Silver incremental (17/12/2026)

Implantado pela CLI com o commit `444674c` (`Files: 19 uploaded`). Duas execuções seguidas, as duas com as 6 tarefas verdes e `TERMINATED SUCCESS`:

| Execução | Início | Duração | O que mostra |
| --- | --- | --- | --- |
| 1ª, com checkpoint novo | 21:50 | cerca de 4 min | As Silvers leem a Bronze inteira uma vez para criar o ponto de partida |
| 2ª, sem dado novo | 21:56 | cerca de 3 min | As Silvers não reprocessam nada |

Comparação da linha do tempo da 2ª execução com a última execução do código antigo (21:42, mesma Bronze, sem dado novo):

| Medida | Código antigo | Silver incremental |
| --- | --- | --- |
| Passos da `silver_estudos` | `planas = achatar…` e agregações sobre a Bronze | `consulta = (…writeStream…)` e a conferência da tabela de log |
| Duração de `silver_estudos` | 29,2 s | 22,4 s |
| Duração de `silver_paises_intervencoes` | 46,9 s | 22,4 s |
| Linhas lidas pelo Job (métrica do Databricks) | 380.773 | 184.892 |
| Linhas gravadas pelo Job (métrica do Databricks) | 52.957 | 275 |

As contagens vêm do painel de métricas do run. As métricas de cada lote ficam no log `ops.silver_lotes`.

## Verificação de segredos

Varredura refeita em 17/12/2026 em **todos os 22 commits** do repositório, nos arquivos de cada commit e nas saídas dos notebooks. A anterior, de 10/12/2026, cobria 14 commits:

| Verificação | Resultado |
| --- | --- |
| Padrões de token conhecidos (Databricks, GitHub, AWS, Google, Slack, chaves privadas, JWT) | Nenhum |
| Atribuições de `api_key`, `secret`, `password`, `token` | Só `nextPageToken` (cursor de paginação da API, não é credencial) |
| Arquivos sensíveis versionados (`.env`, `.pem`, `.databrickscfg`) | Nenhum |
| Endereço do workspace e caminhos de usuário no repositório e no histórico | Nenhum (só o exemplo `dbc-xxxxxxxx-xxxx` do passo a passo) |
| Saídas salvas nos notebooks | 0 nos 6 notebooks |

A API do ClinicalTrials.gov é pública e não usa chave. A autenticação do Databricks fica no perfil da CLI (`~/.databrickscfg`), fora do repositório.

---
Voltar ao [README](../README.md)
