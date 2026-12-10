# ADR-003: Estratégia da landing

- **Status:** aceito
- **Data:** 2026-12-07

## Contexto

A landing guarda o que a API entregou, antes de qualquer tabela. Era preciso decidir o formato dos arquivos, se cada extração preserva o histórico e o que fazer quando a contagem não confere com a API.

## Decisões

1. **Um arquivo por página, com a resposta crua.** Cada resposta da API vira `pagina_0001.json`, `pagina_0002.json` e assim por diante, gravada byte a byte. Com `pageSize=1000` e cerca de 600 estudos por ano, quase toda fatia cabe em uma página.
2. **Pasta com a data da extração, arquivos imutáveis.** Caminho: `/Volumes/ensaios_clinicos/landing/landing/condicao=<slug>/ano=<ano>/extraido_em=<AAAA-MM-DD>/`. A data é em UTC. Se a pasta do dia já existir, o notebook recusa a execução em vez de sobrescrever.
3. **Só grava se a contagem bater.** O notebook baixa todas as páginas em memória e compara a soma dos estudos com o `totalCount` da API. Também exige que não haja `nctId` repetido entre páginas e que a fatia não seja vazia. Se algo falhar, nada é gravado. Depois de gravar, relê os arquivos do disco e confere de novo; se divergir, remove a pasta da extração.

4. **Execução por intervalo de anos.** O notebook recebe `ano_inicial` e `ano_final` e extrai um ano por vez, para não depender de alteração manual. Cada ano termina em `OK`, `PULADO` (já existe extração de hoje, e a API nem é chamada) ou `FALHOU`. A falha de um ano não impede os outros, mas, se algum falhar, o notebook termina em erro. Reexecutar o intervalo é seguro: o que já foi extraído hoje é pulado.

## Motivos

- **Resposta crua:** permite reprocessar se a regra de transformação mudar, e é a evidência do que a fonte disse naquele dia.
- **Pasta datada e imutável:** o mesmo estudo revisado aparece em um arquivo novo, então a Bronze recebe a revisão e a Silver a aplica por `MERGE` com condição de versão. Se o caminho fosse sobrescrito, o Auto Loader (que lê cada caminho uma vez) nunca veria a revisão.
- **Só gravar se bater:** evita deixar na landing um dado possivelmente incompleto que a Bronze leria depois.

## Alternativas descartadas

- Um arquivo por fatia, juntando as páginas: exige montar o JSON antes de gravar e altera o dado bruto.
- Sobrescrever o mesmo caminho: mais simples, mas as revisões não chegam à Bronze.
- Gravar e marcar como divergente: deixa dado possivelmente incompleto na landing.

## Custos aceitos

- A Bronze acumula versões repetidas do mesmo estudo, e o volume cresce a cada extração. Neste tamanho (dezenas de MB) isso não pesa. A Silver deduplica.
- Uma segunda execução no mesmo dia, para a mesma fatia, exige remover a pasta manualmente.
- Se um estudo novo for publicado enquanto as páginas são baixadas, a contagem pode divergir. A solução é rodar de novo.

## Regras operacionais

- Retry com espera crescente (1 s, 2 s, 4 s) só para HTTP 429, 5xx e falhas de rede. Erros 4xx falham na hora.
- Pausa de 1 segundo entre chamadas. Timeout de 30 segundos. Limite de 50 páginas por execução.
- Sem segredos: a API não usa chave.

## Quando revisar

- Se a landing crescer a ponto de pesar na cota, definir uma política de retenção das extrações antigas.
- A carga incremental pelo filtro `LastUpdatePostDate` foi adotada no ADR-009 (a API aceita o filtro: validado com a API real em 09/12/2026).
- Na Etapa 6, avaliar se o Job deve repetir a tarefa por ano (tarefa *For each*, a conferir na documentação e no Free Edition) em vez de usar o laço do notebook.
