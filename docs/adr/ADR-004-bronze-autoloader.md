# ADR-004: Bronze com Auto Loader

- **Status:** aceito
- **Data:** 2026-12-07

## Contexto

A Bronze precisa transformar os arquivos da landing em tabela Delta sem alterar o conteúdo, ler só o que é novo e deixar rastro de origem. O checklist do projeto pede um único notebook parametrizado, com a tabela derivada do parâmetro.

## Decisões

1. **Um widget, `condicao`.** A tabela é `ensaios_clinicos.bronze.estudos_<slug>` (hoje, `estudos_type_2_diabetes`) e a leitura vem de `.../landing/condicao=<slug>/`. O `ano` e o `extraido_em` são colunas de partição lidas do caminho (`cloudFiles.partitionColumns`). Todos os anos entram na mesma tabela.
2. **Uma linha por página, com a estrutura aninhada inferida.** `studies` fica como array de structs (`cloudFiles.inferColumnTypes`), e a Silver faz o `explode`. A Bronze acrescenta `condicao`, `_ingested_at` e `_source_file`.
3. **Checkpoint e schema em um volume próprio**, `ensaios_clinicos.bronze.checkpoints`, em pastas separadas por tabela: `estudos_<slug>/checkpoint` e `estudos_<slug>/schema`. Separar os dois permite reiniciar o stream sem perder o schema inferido.
4. **Evolução de schema no modo padrão (`addNewColumns`).** Se a API trouxer um campo novo, o stream para com `UnknownFieldException`; ao reexecutar, o schema é atualizado (`mergeSchema`). A mudança nunca passa despercebida.
5. **Execução em lote incremental**, `trigger(availableNow=True)`: processa os arquivos novos e para. Não é streaming contínuo.
6. **Conferências que falham de verdade**, ao final do notebook: estudos da Bronze iguais aos da landing por (`ano`, `extraido_em`); nenhum registro em `_rescued_data`; nenhum `nctId` repetido dentro da mesma extração.

## Motivos

- **Auto Loader:** lembra os arquivos já lidos, então reexecutar sem arquivo novo adiciona 0 linhas, e as extrações novas (pasta com outra data) entram sozinhas. É o mecanismo que faz as revisões dos estudos chegarem à Bronze.
- **Tipos inferidos:** para JSON, o padrão do Auto Loader é inferir tudo como texto. Com os tipos inferidos, a Silver acessa os campos aninhados sem conversões.
- **Uma linha por página:** a Bronze fica fiel ao que foi recebido, e o `explode` é decisão da Silver.

## Alternativas descartadas

- Um widget com `condicao` e `ano` (uma tabela por ano): multiplicaria tabelas sem ganho.
- Cada estudo como texto JSON: mais resistente a mudanças de schema, mas adia o parse e perde a validação de tipos na entrada.
- Modo `rescue`: o campo novo iria para `_rescued_data` e o job seguiria, mas o dado novo ficaria escondido até alguém olhar.
- Checkpoint dentro do volume da landing: arriscaria misturar arquivos de controle com dados.

## Custos aceitos

- A Bronze acumula versões repetidas do mesmo estudo (uma por extração). A Silver deduplica por `nctId` e versão.
- Um campo novo na API faz o notebook falhar uma vez antes de incorporá-lo.
- Para refazer a Bronze do zero, é preciso apagar a tabela **e** as pastas `checkpoint` e `schema`, sempre juntas. Apagar só uma das duas duplica ou perde dados.

## Limites

- O notebook roda o Auto Loader no Free Edition (serverless). Em produção, avaliar o Auto Loader em pipelines declarativos, que gerenciam schema e checkpoint (conferir a recomendação atual na documentação).
- A conferência de `nctId` repetido vale dentro de uma extração. O mesmo estudo em extrações diferentes é esperado.

## Quando revisar

Se a API mudar de estrutura com frequência, reavaliar o modo `rescue`. Se o volume crescer, reavaliar o custo de reler a Bronze inteira nas conferências.
