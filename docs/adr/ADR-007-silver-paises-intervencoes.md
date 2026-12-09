# ADR-007 — Silver: países e intervenções por estudo

**Status:** aceito (Etapa 5, passo 2) · **Data:** 08/12/2026

## Contexto
As perguntas Q9 (países) e Q10 (intervenções) precisam de dados que estão em listas dentro de cada estudo (`contactsLocationsModule.locations` e `armsInterventionsModule.interventions`). A `silver.estudos` guarda um estudo por linha e não os contém. A Gold só pode ler a Silver, então a Silver precisa ganhar tabelas próprias.

## Decisões

| Item | Decisão |
|---|---|
| Notebook | `03_silver_estudos_paises_intervencoes.ipynb`, que cria e carrega as duas tabelas. O nome diz o conteúdo e mantém a ordem entre o 03 e o 04 |
| Origem | A mesma Bronze da `silver.estudos`. Cada estudo usa a versão mais recente, com o mesmo desempate (versão, ingestão, arquivo). Assim as três tabelas ficam na mesma versão do estudo |
| `silver.estudos_paises` | Grão: um país por estudo. Vários locais no mesmo país contam uma vez, e `qtd_locais` guarda quantos. Chave: `nct_id`, `pais` |
| `silver.estudos_intervencoes` | Grão: uma intervenção por estudo. Chave: `nct_id`, `intervencao_nome`, `intervencao_tipo` |
| Nome da intervenção | Mantém o nome original (sem espaços sobrando) e `intervencao_nome_normalizado` em minúsculas. A Gold agrupa pelo normalizado e conta estudos distintos, porque "Placebo" e "placebo" no mesmo estudo ocupam duas linhas |
| Tipo vazio | Vira `NAO_INFORMADO`, porque a chave não pode ter nulo (nulo nunca é igual a nulo no `MERGE`) |
| Versão | Herdada do estudo (`data_atualizacao`). O `MERGE` só atualiza se ela for maior. Contrato explícito, `COMMENT` e Change Data Feed, como na `silver.estudos` |
| Idempotência | O `MERGE` roda duas vezes por tabela, e o segundo tem que alterar 0 linhas |

## Regras de qualidade

| Regra | O que verifica | Destino |
|---|---|---|
| F1 | Estudo da tabela que não existe na `silver.estudos` (órfão), em cada tabela | Falha o Job antes do `MERGE` |
| F2 | Local sem país (nulo ou em branco) | Removido; a contagem é mostrada |
| F3 | Intervenção sem nome (nulo ou em branco) | Removida; a contagem é mostrada |
| F4 | Chave duplicada depois da limpeza, em cada tabela | Falha o Job |

## Limitações
- Se a API remover um país ou uma intervenção de um estudo, a linha antiga continua na tabela, porque o `MERGE` não apaga. Resolver exigiria apagar e reinserir por estudo, o que ficou fora do prazo.
- Estudos sem local ou sem intervenção não aparecem nas tabelas. A Gold precisa tratar isso (ex.: linha `SEM PAIS INFORMADO` na Q9).
- Os nomes de país e de intervenção vêm do texto livre da API; variações de escrita (ex.: "United States" e "USA") não são unificadas. Só espaços e caixa são tratados.
- A soma de estudos por país na Gold **não** é igual ao total de estudos, porque um estudo pode ter vários países. A conferência da Q9 e da Q10 é por estudos distintos, e o ADR-006 explica a conferência das outras tabelas.
- O `MERGE` com Delta foi testado apenas no Databricks; localmente foram validadas a sintaxe e a lógica de preparação.
