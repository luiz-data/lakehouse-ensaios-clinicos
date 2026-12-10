# Lakehouse Ensaios Clínicos

Pipeline de engenharia de dados de ponta a ponta no **Databricks Free Edition**: da API pública do ClinicalTrials.gov até 10 tabelas Gold que respondem perguntas de negócio, orquestrado por um Job versionado em bundle (`databricks.yml`).

**Em números:** 3.759 estudos de diabetes tipo 2 (2020 a 2025) · 4 camadas · 14 tabelas (Bronze 1, Silver 3, Gold 10) · 6 tarefas no Job · 0 segredos no repositório.

**Para rodar:** conta gratuita, 7 comandos, cerca de 5 minutos de execução. Veja [Como executar](#como-executar).

---

## Pergunta de negócio

> **Como é o panorama dos estudos clínicos de diabetes tipo 2 publicados entre 2020 e 2025: quantos são, de que tipo e fase, quem os patrocina, quanto tempo levam, onde acontecem e o que testam?**

Cada tabela Gold responde uma pergunta:

| # | Pergunta | Tabela Gold |
| --- | --- | --- |
| 1 | Quantos estudos foram publicados por ano e por tipo? | `estudos_por_ano_tipo` |
| 2 | Como se distribuem por fase? | `estudos_por_fase` |
| 3 | Qual a situação atual dos estudos, por ano de publicação? | `status_por_ano` |
| 4 | Quem patrocina, por ano (classe do patrocinador)? | `patrocinador_classe_por_ano` |
| 5 | Quais os 10 maiores patrocinadores? | `top_patrocinadores` |
| 6 | Que parcela tem resultados publicados, por fase? | `resultados_por_fase` |
| 7 | Quanto tempo leva do início à conclusão primária, por fase? | `duracao_por_fase` |
| 8 | Qual o tamanho típico dos estudos (mediana de participantes)? | `participantes_por_fase_tipo` |
| 9 | Em quais países se concentram? | `estudos_por_pais` |
| 10 | Quais as intervenções mais estudadas? | `top_intervencoes` |

## Fonte dos dados

- **API:** ClinicalTrials.gov API v2 (NLM/NIH), `https://clinicaltrials.gov/api/v2/studies`. Pública, JSON, **sem chave**.
- **Fatia:** condição `type 2 diabetes` × ano da primeira publicação do estudo (`StudyFirstPostDate`), de 2020 a 2025.
- **Paginação:** `pageSize` até 1000 e cursor `nextPageToken`. Cada ano é conferido contra o `totalCount` da API; nada é gravado se divergir.
- **Carga incremental:** depois da primeira carga, só os estudos alterados (`LastUpdatePostDate`) são pedidos à API. Detalhes na [ADR-009](docs/adr/ADR-009-carga-incremental.md).

## Arquitetura

```mermaid
flowchart LR
    API["ClinicalTrials.gov<br/>API v2"] -->|"extração por ano<br/>conferida com totalCount"| LAND

    subgraph UC["Catálogo ensaios_clinicos (Unity Catalog)"]
        LAND["landing<br/>JSON bruto em volume<br/>pastas imutáveis"] -->|"Auto Loader"| BRZ["bronze<br/>estudos_type_2_diabetes"]
        BRZ -->|"MERGE por nct_id<br/>regras R1 a R5"| SLV["silver.estudos"]
        BRZ -->|"MERGE + trava de 5%<br/>regras F1 a F4"| SLVF["silver.estudos_paises<br/>silver.estudos_intervencoes"]
        SLV --> GLD["gold<br/>10 tabelas"]
        SLVF --> GLD
    end

    JOB["Job pipeline-ensaios-clinicos<br/>definido em databricks.yml"] -. orquestra .-> UC
```

Ordem das tarefas do Job (dependência de dados, não só de tempo):

```mermaid
flowchart LR
    A[setup] --> B[extracao_landing] --> C[bronze_estudos] --> D[silver_estudos] --> E[silver_paises_intervencoes] --> F[gold]
    D --> F
```

| Camada | Onde | O que faz |
| --- | --- | --- |
| Landing | `/Volumes/ensaios_clinicos/landing/landing/condicao=<slug>/ano=<ano>/extraido_em=<data UTC>/` | Resposta da API como veio. Pastas **imutáveis**: uma extração nunca sobrescreve outra |
| Bronze | `ensaios_clinicos.bronze.estudos_type_2_diabetes` | Ingestão com Auto Loader, transformação mínima e colunas de auditoria |
| Silver | `ensaios_clinicos.silver.estudos`, `estudos_paises`, `estudos_intervencoes` | Tabelas tipadas, com contrato, `COMMENT` em cada coluna, `MERGE` e regras de qualidade |
| Gold | `ensaios_clinicos.gold.*` (10 tabelas) | Agregações por pergunta, recriadas com `CREATE OR REPLACE TABLE` e conferidas com a Silver |

## Decisões principais

| Tema | Decisão | Registro |
| --- | --- | --- |
| Fonte e fatia | ClinicalTrials.gov, diabetes tipo 2, por ano | [ADR-001](docs/adr/ADR-001-fonte-e-fatia.md) |
| Catálogo | Um catálogo, um schema por camada, `landing` como schema próprio | [ADR-002](docs/adr/ADR-002-estrutura-do-catalogo.md) |
| Landing | Pastas imutáveis por extração, conferência com `totalCount` | [ADR-003](docs/adr/ADR-003-estrategia-da-landing.md) |
| Bronze | Auto Loader com `availableNow` e checkpoint em volume | [ADR-004](docs/adr/ADR-004-bronze-autoloader.md) |
| **Grão** | **1 linha por estudo** na `silver.estudos` | [ADR-005](docs/adr/ADR-005-silver.md) |
| **Chave** | **`nct_id`** (identificador do estudo na API) | [ADR-005](docs/adr/ADR-005-silver.md) |
| **Versão** | **`data_atualizacao`** (de `lastUpdatePostDate`); o `MERGE` só atualiza se a versão nova for maior (`>`) | [ADR-005](docs/adr/ADR-005-silver.md) |
| **Escopo** | Todos os estudos da condição, **sem filtro**: 3.759 estudos, 2.993 INTERVENTIONAL e 766 OBSERVATIONAL | [ADR-005](docs/adr/ADR-005-silver.md) |
| Tabelas filhas | Países (`nct_id`, `pais`) e intervenções (`nct_id`, nome, tipo), com `DELETE` limitado à condição e trava de 5% | [ADR-007](docs/adr/ADR-007-silver-paises-intervencoes.md) |
| Gold | Uma tabela por pergunta, soma conferida com a Silver | [ADR-006](docs/adr/ADR-006-gold.md) |
| Job e bundle | 6 tarefas com `depends_on`, serverless, `max_concurrent_runs: 1` | [ADR-008](docs/adr/ADR-008-job-e-bundle.md) |
| Carga incremental | Filtro por data de atualização, estado lido das pastas da landing | [ADR-009](docs/adr/ADR-009-carga-incremental.md) |

## Qualidade de dados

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

## Como executar

Pré-requisitos: conta [Databricks Free Edition](https://www.databricks.com/learn/free-edition), Git e Terminal. Não precisa de chave de API.

**1. Instalar a CLI do Databricks** (Mac, com Homebrew):
```bash
brew tap databricks/tap
brew trust databricks/tap
brew install databricks
databricks --version
```
Esperado: uma versão, como `Databricks CLI v1.30.0`. Em outros sistemas, veja a [documentação oficial da CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install).

**2. Clonar o repositório e entrar na pasta:**
```bash
git clone https://github.com/luiz-data/lakehouse-ensaios-clinicos.git
cd lakehouse-ensaios-clinicos
ls
```
Esperado: `databricks.yml`, `docs`, `notebooks`, `tests` e `README.md`. Os comandos do bundle só funcionam **dentro desta pasta**, onde está o `databricks.yml`.

**3. Entrar na sua conta.** Use o endereço do seu workspace (a URL do navegador quando você abre o Databricks):
```bash
databricks auth login --host https://SEU-WORKSPACE.cloud.databricks.com --profile free
databricks auth profiles
```
Esperado: o navegador abre para autorizar, e o perfil `free` aparece com `Valid: YES`. A credencial fica no seu computador (`~/.databrickscfg`), nunca no repositório.

**4. Validar o bundle:**
```bash
databricks bundle validate -t dev -p free
```
Esperado: `Validation OK!`.

**5. Implantar (cria o Job no seu workspace):**
```bash
databricks bundle deploy -t dev -p free
```
Esperado: `Resources: 1 created`. Em **Jobs & Pipelines** aparece `[dev seu-usuario] pipeline-ensaios-clinicos`, com 6 tarefas.

**6. Executar o Job.** Pela tela (**Run now**) ou pela CLI:
```bash
databricks bundle run pipeline_ensaios_clinicos -t dev -p free
```
Esperado: as 6 tarefas verdes em cerca de 5 minutos. Num workspace novo, a primeira execução faz a carga completa sozinha. Uma segunda execução em seguida mostra a idempotência: nada novo na API e `MERGE` alterando 0 linhas.

**7. Conferir o resultado.** Em cada tarefa, abra a saída do notebook para ver o resumo e as conferências. No **Catalog Explorer**, abra `ensaios_clinicos` e consulte as tabelas, por exemplo no SQL Editor:
```sql
SELECT * FROM ensaios_clinicos.gold.estudos_por_ano_tipo ORDER BY 1;
```

**Parâmetros.** O Job aceita `condicao` (padrão `type 2 diabetes`), `ano_inicial` (`2020`), `ano_final` (`2025`) e `modo` (`incremental` ou `completa`). Mude-os em **Run now with different parameters** ou, no deploy, com `--var`. Mudar a condição cria outra pasta na landing e outra tabela Bronze.

**Se algo der errado**

| Sintoma | Causa provável | O que fazer |
| --- | --- | --- |
| `command not found: databricks` | CLI não instalada | Repetir o passo 1 |
| `Refusing to load formula ... untrusted tap` | Homebrew novo exige confiar no tap | `brew trust databricks/tap` |
| `unable to locate bundle root` | Comando fora da pasta do projeto | `cd` para a pasta que contém `databricks.yml` |
| Perfil com `Valid: NO` | Login vencido | Repetir o `auth login` |
| Tarefa vermelha | Regra de qualidade que falha de propósito, ou erro de rede | Ler a saída da tarefa; as tarefas seguintes não rodam |

Para rodar os **testes locais** (sem conta nem internet), veja [`tests/LEIA-ME.md`](tests/LEIA-ME.md).

## Evidências da execução

| Verificação | Resultado |
| --- | --- |
| Extração contra a API | Cada ano conferido com o `totalCount`; carga inicial de 3.758 estudos e, depois da extração incremental, 3.759 (18 alterados: 17 atualizados e 1 inserido) |
| Filtro incremental na API real | 639 estudos de 2022 sem o filtro de atualização, 7 com ele |
| Custo do incremental | 6 chamadas e 0,57 MB para os 6 anos; no run seguinte, 1 chamada e 0 MB (os anos já extraídos no dia foram pulados) |
| Bronze | 11 arquivos na landing e 11 na Bronze; 3.776 registros (3.759 estudos + 17 versões antigas dos estudos atualizados); `Confere: True` |
| Silver | 3.759 estudos, unicidade `nct_id` confirmada, `MERGE` 1 e 2 alterando 0 no run sem novidade |
| Idempotência | Carga incremental: `MERGE` 1 atualizou 17 e inseriu 1; `MERGE` 2 alterou 0. No Job, segunda execução com `MERGE` em 0 |
| Silver filhas | 4.761 países e 6.467 intervenções; 3.503 estudos com país e 256 sem; 3.501 com intervenção e 258 sem |
| Gold | 10 de 10 tabelas; soma de `qtd_estudos` igual ao total da Silver (3.759) nas 8 primeiras, e conferência própria nas Q9 e Q10 |
| Job | Duas execuções verdes, 6 de 6 tarefas, serverless (5m 2s e 4m 1s) |

## Limitações e próximos passos

- **A Silver relê a Bronze inteira** a cada execução. Isso é barato com milhares de estudos, e é o que torna seguro o `DELETE` das tabelas filhas. Se a Silver passar a ler só o que é novo, essa cláusula precisa ser desligada. Veja [ADR-005](docs/adr/ADR-005-silver.md) e [ADR-007](docs/adr/ADR-007-silver-paises-intervencoes.md).
- **A versão é só uma data.** Duas alterações do mesmo estudo no mesmo dia da API contam como uma. Evolução possível: comparar também um hash das colunas.
- **Estudos removidos do registro não são detectados** pelo modo incremental; seria preciso comparar a lista completa de identificadores.
- **No mesmo dia UTC**, anos já extraídos aparecem como `PULADO`; as mudanças do resto do dia entram na próxima execução, graças à margem de 1 dia.
- **A carga a partir do vazio pelo Job** não foi executada de ponta a ponta: foi validada camada por camada e, depois, o Job rodou duas vezes sobre o ambiente carregado. A criação do catálogo, dos schemas e dos volumes a partir do zero é feita pelo `00_setup`.
- **Sem agendamento nem integração contínua:** o projeto é de portfólio e a execução é manual.
- **Free Edition:** uso não comercial, sem SLA e com cota diária de computação serverless. Este projeto não representa produção.

## Estrutura do repositório

```
README.md
databricks.yml        Job e deploy (bundle), alvo dev
notebooks/            00_setup, 01_extracao_landing, 02_bronze_estudos,
                      03_silver_estudos, 03_silver_estudos_paises_intervencoes, 04_gold
docs/adr/             9 decisões de arquitetura
tests/                testes locais com Spark local e API simulada
```

## Etapas do projeto

- [x] 1. Fundação: catálogo, schemas, volumes e ADRs
- [x] 2. Extração para a landing, conferida contra `totalCount`
- [x] 3. Bronze parametrizada
- [x] 4. Silver com contrato, `MERGE` e regras de qualidade
- [x] 5. Gold
- [x] 6. Job no bundle, deploy e execução
- [x] 7. README final e entrega

## Fonte dos dados

Dados do ClinicalTrials.gov, U.S. National Library of Medicine. Confira os [termos de uso](https://clinicaltrials.gov/about-site/terms-conditions) da fonte antes de reutilizar os dados.
