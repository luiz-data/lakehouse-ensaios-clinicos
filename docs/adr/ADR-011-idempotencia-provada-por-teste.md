# ADR-011 — Idempotência provada por teste, fora do Job

**Status:** aceito (pós-entrega) · **Data:** 17/12/2026

## Contexto
Até aqui os notebooks da Silver rodavam o `MERGE` **duas vezes** em toda execução do Job, e o segundo tinha que alterar 0 linhas. Isso provava a idempotência, mas tinha dois custos: dobrava o trabalho de escrita da Silver a cada execução e misturava, no código de produção, uma verificação que serve para desenvolvimento. A avaliação do projeto apontou o problema e sugeriu deixar a prova nos testes.

## Decisão

| Item | Decisão | Por quê |
| --- | --- | --- |
| Job | Um `MERGE` por tabela, em `03_silver_estudos` e `03_silver_estudos_paises_intervencoes` | Metade do trabalho de escrita; o notebook faz só o que a produção precisa |
| Prova | `tests/test_idempotencia_merge.py` executa **os próprios notebooks** sobre tabelas Delta locais e repete a carga: tem que alterar 0 linhas | Testa o código real, não uma cópia, com `MERGE` de verdade |
| Cenários | Sete, de A a G (carga inicial, versão mais nova, mesma versão, versão antiga atrasada, estudo sem filhos, checkpoint apagado e regra que falha), descritos na [ADR-012](ADR-012-carga-incremental-da-silver.md) e no cabeçalho do teste | Cobrem a carga inicial, a atualização com remoção de filhas e a margem de 1 dia da extração incremental |
| Automação | GitHub Actions (`.github/workflows/testes.yml`) roda todos os testes a cada push e pull request, com `EXIGIR_DELTA=1` | A prova deixa de depender de alguém lembrar de rodar |
| Pulo local | Sem `delta-spark` ou sem rede para o Maven, o teste sai com "PULADO"; no GitHub, `EXIGIR_DELTA=1` transforma o pulo em falha | Quem clona não fica travado, mas o CI nunca finge que testou |
| Conferência que continua no Job | A trava de 5% e a conferência de que o `MERGE` apagou o que a trava previu | São proteções de dados em produção, não prova de idempotência |

## O que continua valendo
Reexecutar o Job sem dado novo continua alterando 0 linhas, porque o `MERGE` só atualiza quando a versão é mais nova (`>`). A diferença é que o Job não prova mais isso toda vez: o resumo da Silver mostra o resultado do único `MERGE`, que sem novidade é `0 / 0 / 0`.

## Consequências
- O Job fica mais barato e o código de produção, mais simples.
- A evidência de idempotência passa a ser o teste e o histórico do GitHub Actions. As evidências anteriores (carga incremental com `MERGE` 1 em 17 atualizadas e 1 inserida e `MERGE` 2 em 0, e a prova da linha falsa) continuam registradas em [evidencias](../evidencias.md) como parte do histórico da entrega.
- O teste foi escrito sem poder rodar o Delta no ambiente em que o código foi preparado (sem acesso ao Maven). A **primeira execução no GitHub Actions é a validação**. Se falhar por causa do ambiente, o ajuste é no teste ou no workflow, não no notebook.

## Limitações
- O teste usa nomes de tabela de um nível (sem Unity Catalog), porque o Spark local não tem catálogos. Ele troca esses nomes nas células dos notebooks e falha se o trecho trocado deixar de existir, para não passar sem testar.
- O teste cobre o `MERGE` do Delta local, não o do Databricks. As duas implementações seguem a mesma especificação, mas métricas de execução (como `num_affected_rows`) podem diferir; o notebook já tem um plano B por `DESCRIBE HISTORY`.
- Esta ADR trata da prova de idempotência. A leitura incremental da Bronze (a outra parte do custo) é a [ADR-012](ADR-012-carga-incremental-da-silver.md), e o mesmo teste foi estendido para ela.
