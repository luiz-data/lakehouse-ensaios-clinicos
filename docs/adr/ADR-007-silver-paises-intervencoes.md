# ADR-007 — Silver: países e intervenções por estudo

**Status:** aceito (Etapa 5, passo 2) · **Data:** 08/12/2026

## Contexto
As perguntas Q9 (países) e Q10 (intervenções) precisam de dados que estão em listas dentro de cada estudo (`contactsLocationsModule.locations` e `armsInterventionsModule.interventions`). A `silver.estudos` guarda um estudo por linha e não os contém. A Gold só pode ler a Silver, então a Silver precisa ganhar tabelas próprias.

## Decisões

| Item | Decisão |
|---|---|
| Notebook | `03_silver_estudos_paises_intervencoes.ipynb`, que cria e carrega as duas tabelas. O nome diz o conteúdo e mantém a ordem entre o 03 e o 04 |
| Origem | A mesma Bronze da `silver.estudos`, lida de forma incremental ([ADR-012](ADR-012-carga-incremental-da-silver.md)). Em cada lote, cada estudo usa a versão mais recente, com o mesmo desempate (versão, ingestão, arquivo), e só entra se for a versão que está na `silver.estudos`. Assim as três tabelas ficam na mesma versão do estudo |
| `silver.estudos_paises` | Grão: um país por estudo. Vários locais no mesmo país contam uma vez, e `qtd_locais` guarda quantos. Chave: `nct_id`, `pais` |
| `silver.estudos_intervencoes` | Grão: uma intervenção por estudo. Chave: `nct_id`, `intervencao_nome`, `intervencao_tipo` |
| Nome da intervenção | Mantém o nome original (sem espaços sobrando) e `intervencao_nome_normalizado` em minúsculas. A Gold agrupa pelo normalizado e conta estudos distintos, porque "Placebo" e "placebo" no mesmo estudo ocupam duas linhas |
| Tipo vazio | Vira `NAO_INFORMADO`, porque a chave não pode ter nulo (nulo nunca é igual a nulo no `MERGE`) |
| Versão | Herdada do estudo (`data_atualizacao`). O `MERGE` só atualiza se ela for maior. Contrato explícito, `COMMENT` e Change Data Feed, como na `silver.estudos` |
| Idempotência | O Job roda um `MERGE` por tabela em cada lote e confere que apagou o que a trava previu. A prova de que repetir a carga altera 0 linhas está em `tests/test_idempotencia_merge.py` ([ADR-011](ADR-011-idempotencia-provada-por-teste.md)) |
| Remoções | **Troca por estudo** ([ADR-012](ADR-012-carga-incremental-da-silver.md)): a origem do `MERGE` marca cada linha como `UPSERT` ou `DELETE`, e o `DELETE` é o país ou a intervenção que a API retirou de um estudo do lote. A tabela passa a espelhar a versão mais recente de cada estudo. (Na entrega original era `WHEN NOT MATCHED BY SOURCE AND t.condicao = '<condição>' THEN DELETE`, contra a Bronze inteira) |
| Coluna `condicao` | Entra nas duas tabelas (contrato novo, segunda coluna). Delimita o que o `MERGE` pode apagar: uma carga de outra condição nunca apaga as linhas desta |
| Trava de exclusão | Antes do `MERGE`, o notebook conta quantas linhas o lote apagaria e compara com o total de linhas da condição. Acima de **5%**, o lote falha **sem gravar**, porque uma entrada vazia por erro parece uma remoção em massa. Depois do `MERGE`, as linhas apagadas têm que ser iguais às previstas |

## Regras de qualidade

| Regra | O que verifica | Destino |
|---|---|---|
| F1 | Estudo do lote que não existe na `silver.estudos` (órfão) | Falha o lote antes do `MERGE` |
| F5 | Estudo do lote com versão mais nova que a da `silver.estudos` (o notebook de estudos não rodou antes) | Falha o lote antes do `MERGE` |
| F2 | Local sem país (nulo ou em branco) | Removido; a contagem é mostrada |
| F3 | Intervenção sem nome (nulo ou em branco) | Removida; a contagem é mostrada |
| F4 | Chave duplicada depois da limpeza, em cada tabela | Falha o lote |
| Trava | O lote apagaria mais de 5% das linhas da condição | Falha o lote antes do `MERGE` |

## Limitações
- Com a leitura incremental, a cláusula `NOT MATCHED BY SOURCE` foi **retirada** (ela apagaria tudo o que não veio no lote). O apagar agora é por estudo do lote, em um único `MERGE`, e a trava de 5% continua como proteção.
- Se o conteúdo de um estudo mudar sem mudar a data de atualização (ex.: duas alterações no mesmo dia), a atualização não entra, mas uma remoção entra. A versão por hash, citada no ADR-005, resolveria isso.
- Um estudo que apareça em duas condições mantém a `condicao` da primeira carga. Com uma única condição no projeto, isso não ocorre hoje.
- Mudar o contrato (coluna `condicao`) exige recriar as duas tabelas filhas: `DROP TABLE` nas duas e uma execução do notebook, que as reconstrói a partir da Bronze.
- Estudos sem local ou sem intervenção não aparecem nas tabelas. A Gold precisa tratar isso (ex.: linha `SEM PAIS INFORMADO` na Q9).
- Os nomes de país e de intervenção vêm do texto livre da API; variações de escrita (ex.: "United States" e "USA") não são unificadas. Só espaços e caixa são tratados.
- A soma de estudos por país na Gold **não** é igual ao total de estudos, porque um estudo pode ter vários países. A conferência da Q9 e da Q10 é por estudos distintos, e o ADR-006 explica a conferência das outras tabelas.
- O `MERGE` com Delta foi testado apenas no Databricks; localmente foram validadas a sintaxe e a lógica de preparação.
