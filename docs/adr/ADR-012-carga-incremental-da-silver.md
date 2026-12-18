# ADR-012 — Carga incremental da Silver

**Status:** aceito (pós-entrega) · **Data:** 17/12/2026

## Contexto
Os notebooks da Silver liam a Bronze inteira a cada execução (`spark.table(BRONZE)` com `cache()`), mesmo quando a extração incremental trazia só alguns estudos. Com milhares de estudos isso é barato, mas o custo cresce com o volume e não com o que mudou. Havia ainda um acoplamento escondido: o `DELETE` das tabelas filhas (`WHEN NOT MATCHED BY SOURCE`) só era seguro porque a origem era a Bronze **inteira** (ADR-007 e item 5 da ADR-010). A avaliação do projeto apontou o custo e pediu leitura só do que é novo.

## Opções avaliadas

| Opção | Como controla "o que já li" | Veredito |
| --- | --- | --- |
| **A. Structured Streaming `availableNow`, com checkpoint** | O Spark guarda a posição na Bronze (Delta) em um checkpoint no volume | **Escolhida:** o controle é do motor, o lote com falha é repetido, sem código de controle próprio |
| B. Change Data Feed da Bronze (`readChangeFeed`) | Código guarda a última versão lida em uma tabela de controle | Mesmo resultado com mais peças, e exige ligar o CDF na Bronze |
| C. Marca d'água por `_ingested_at` | Código guarda o maior `_ingested_at` processado | Descartada: linhas gravadas em paralelo ou fora de ordem podem ficar para trás |
| D. Lakeflow Declarative Pipelines (`AUTO CDC`) | Declarativo, gerido pela plataforma | Roteiro futuro: reescreve o projeto, e a Free Edition permite um pipeline ativo por tipo |

## Decisão

| Item | Decisão | Por quê |
| --- | --- | --- |
| Leitura | `spark.readStream.table(BRONZE)` com `trigger(availableNow=True)` e `foreachBatch`. Sem novidade na Bronze, o notebook termina em segundos | Lê só o que a Bronze recebeu desde a última execução |
| Checkpoint | Um por notebook, em `bronze/checkpoints/silver_estudos_<slug>` e `silver_filhas_<slug>` | A Silver de estudos e as filhas avançam de forma independente |
| Lote | Cada lote é achatado, medido pelas regras, deduplicado por `nct_id` e carregado com **um** `MERGE` | A idempotência continua vindo do `MERGE` com `>` na versão |
| Falha | Regra de FALHAR ou trava violada derruba o **lote**: nada daquele lote é gravado, o checkpoint não avança e o lote é repetido na próxima execução. Lotes anteriores da mesma execução já estão gravados | Mesma garantia de antes, agora por lote |
| Filhas: troca por estudo | A origem do `MERGE` marca cada linha como `UPSERT` ou `DELETE`. O `DELETE` é o que o estudo tinha na tabela e a versão nova não tem mais. O `NOT MATCHED BY SOURCE` sai | O apagar passa a alcançar só os estudos do lote, nunca a tabela inteira. É um único `MERGE` atômico |
| Filhas: quem entra | Só o estudo cuja versão no lote é **igual** à da `silver.estudos`, e mais nova que a da tabela filha (ou ainda sem linhas) | Uma versão antiga que chega atrasada não volta; repetir o lote não altera nada |
| Novas regras | F1 passa a ser por estudo do lote (órfão). F5 falha se o lote tem estudo mais novo que a `silver.estudos` (a ordem do Job foi quebrada) | Garante que as três tabelas falam da mesma versão do estudo |
| Trava de 5% | Linhas que o lote apagaria, sobre o total de linhas da condição. Acima do limite, o lote falha antes do `MERGE` | Continua sendo proteção contra entrada vazia por erro |
| Métricas | Cada lote grava no log `ops.silver_lotes` (formato longo: execução, tabela, métrica, valor). O resumo lê de lá | Na computação serverless, variáveis e `print` dentro do lote não chegam ao notebook. O log também serve de histórico (item 4 da ADR-010) |
| Conferências finais | Só nas Silvers: unicidade da chave, não vazia e sem órfãos. Cada lote confere que seus estudos estão na Silver na versão esperada | A conferência "Silver igual à Bronze" relia a Bronze inteira. A reconciliação com a Bronze fica sob demanda (docs/qualidade-de-dados.md) |
| Sem `cache()` | Os notebooks não usam `cache()`/`persist()` | A computação serverless não o suporta; os lotes são pequenos |

## Como reprocessar tudo
Apagar a pasta do checkpoint do notebook (volume `bronze/checkpoints/silver_*`) e executar de novo. A Silver lê a Bronze inteira uma vez e, como as versões já estão nas tabelas, **nada é alterado** (prova no teste, cenário F). É a rede de segurança do desenho.

## Primeira execução depois desta mudança
Não existe checkpoint ainda, então a primeira execução lê a Bronze inteira. O esperado, sobre o ambiente já carregado, é `MERGE` com 0 linhas afetadas nas três tabelas e as mesmas contagens de antes (3.759 estudos). As execuções seguintes sem dado novo mostram `Lotes processados: 0`.

## Consequências
- O custo de cada execução passa a seguir o que mudou na Bronze, não o tamanho dela.
- O resumo da Silver agora é lido do log `ops.silver_lotes`. O schema `ops` e a tabela são criados pelo `00_setup`.
- A prova (teste com Delta no GitHub Actions) ganhou sete cenários: carga inicial, estudo atualizado, mesma versão, versão antiga atrasada, estudo sem filhos, checkpoint apagado e regra que falha ([ADR-011](ADR-011-idempotencia-provada-por-teste.md)).

## Limitações e riscos
- **A Bronze tem que ser só de acréscimo.** O Delta, como fonte de streaming, falha se linhas da Bronze forem atualizadas ou apagadas. O Auto Loader só acrescenta; limpar a Bronze exige apagar também os checkpoints da Silver (e o da Bronze, como já dizia a ADR-010).
- **Um registro ruim trava a carga.** O lote que viola uma regra de FALHAR é repetido a cada execução até alguém resolver. Quarentena de registros rejeitados continua no roteiro (item 7 da ADR-010).
- **`foreachBatch` na computação serverless não foi validado no ambiente em que o código foi preparado.** O desenho evita o que costuma divergir (variáveis globais, `cache()`, `print` dentro do lote), mas a primeira execução no Databricks é a validação real.
- Estudos removidos da API continuam sem detecção (item 6 da ADR-010): o modo incremental só vê o que mudou.
- A versão continua sendo só uma data (item 2 da ADR-010): duas alterações no mesmo dia, a segunda não entra.
- Se o `data_atualizacao` de um estudo não mudar mas o conteúdo mudar, as filhas não são trocadas (a troca depende da versão subir).
