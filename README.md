# Lakehouse Ensaios Clínicos

Pipeline de engenharia de dados de ponta a ponta no **Databricks Free Edition**: da API pública do ClinicalTrials.gov até 10 tabelas Gold que respondem perguntas de negócio, orquestrado por um Job versionado em bundle (`databricks.yml`).

**Em números:** 3.759 estudos de diabetes tipo 2 (2020 a 2025) · 4 camadas · 14 tabelas · 6 tarefas no Job · 3 execuções verdes · 0 segredos no repositório.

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

**ClinicalTrials.gov API v2** (NLM/NIH), `https://clinicaltrials.gov/api/v2/studies`: pública, JSON, sem chave. A fatia é a condição `type 2 diabetes` por ano da primeira publicação (`StudyFirstPostDate`), de 2020 a 2025. A extração pagina com `nextPageToken`, confere cada ano com o `totalCount` da API e, depois da primeira carga, pede só os estudos alterados ([ADR-009](docs/adr/ADR-009-carga-incremental.md)).

## Arquitetura

```mermaid
flowchart TB
    API["<b>ClinicalTrials.gov</b><br/>API v2"]
    JOB["<b>Job pipeline-ensaios-clinicos</b><br/>definido em databricks.yml"]

    subgraph UC["Catálogo ensaios_clinicos (Unity Catalog)"]
        LAND["<b>Landing</b><br/>JSON bruto em volume<br/>pastas imutáveis"]
        BRZ["<b>Bronze</b><br/>estudos_type_2_diabetes"]
        SLV["<b>Silver</b><br/>estudos<br/>lê só o que é novo<br/>MERGE por nct_id<br/>regras R1 a R5"]
        SLVF["<b>Silver filhas</b><br/>estudos_paises<br/>estudos_intervencoes<br/>troca por estudo<br/>trava de 5%, regras F1 a F5"]
        GLD["<b>Gold</b><br/>10 tabelas<br/>soma conferida com a Silver"]
    end

    API -->|"extração por ano<br/>conferida com totalCount"| LAND
    LAND -->|"Auto Loader"| BRZ
    BRZ -->|"só o que é novo<br/>(checkpoint)"| SLV
    BRZ -->|"só o que é novo<br/>(checkpoint)"| SLVF
    SLV --> GLD
    SLVF --> GLD
    JOB -. "orquestra as 6 tarefas" .-> UC

    classDef externo fill:#ffffff,stroke:#4a5568,color:#1a202c
    classDef landing fill:#e6f0fa,stroke:#2b6cb0,color:#1a202c
    classDef bronze fill:#f3dfcb,stroke:#9c5a1a,color:#1a202c
    classDef silver fill:#e4e7eb,stroke:#5a6472,color:#1a202c
    classDef gold fill:#fbefb8,stroke:#b7931a,color:#1a202c
    class API,JOB externo
    class LAND landing
    class BRZ bronze
    class SLV,SLVF silver
    class GLD gold
```

Tarefas do Job, na ordem de dependência: `setup` → `extracao_landing` → `bronze_estudos` → `silver_estudos` → `silver_paises_intervencoes` → `gold` (a `gold` depende das duas Silver).

## Decisões principais

| Tema | Decisão | Registro |
| --- | --- | --- |
| **Grão** | **1 linha por estudo** na `silver.estudos` | [ADR-005](docs/adr/ADR-005-silver.md) |
| **Chave** | **`nct_id`** (identificador do estudo na API) | [ADR-005](docs/adr/ADR-005-silver.md) |
| **Versão** | **`data_atualizacao`** (de `lastUpdatePostDate`); o `MERGE` só atualiza se a versão nova for maior (`>`) | [ADR-005](docs/adr/ADR-005-silver.md) |
| **Escopo** | Todos os estudos da condição, **sem filtro**: 3.759 estudos, 2.993 INTERVENTIONAL e 766 OBSERVATIONAL | [ADR-005](docs/adr/ADR-005-silver.md) |
| Fonte e fatia | ClinicalTrials.gov, diabetes tipo 2, por ano | [ADR-001](docs/adr/ADR-001-fonte-e-fatia.md) |
| Catálogo | Um catálogo, um schema por camada, `landing` como schema próprio | [ADR-002](docs/adr/ADR-002-estrutura-do-catalogo.md) |
| Landing | Pastas imutáveis por extração, conferência com `totalCount` | [ADR-003](docs/adr/ADR-003-estrategia-da-landing.md) |
| Bronze | Auto Loader com `availableNow` e checkpoint em volume | [ADR-004](docs/adr/ADR-004-bronze-autoloader.md) |
| Gold | Uma tabela por pergunta, soma conferida com a Silver | [ADR-006](docs/adr/ADR-006-gold.md) |
| Tabelas filhas | Países e intervenções, com troca por estudo em um único `MERGE` e trava de 5% | [ADR-007](docs/adr/ADR-007-silver-paises-intervencoes.md) |
| Job e bundle | 6 tarefas com `depends_on`, serverless, `max_concurrent_runs: 1` | [ADR-008](docs/adr/ADR-008-job-e-bundle.md) |
| Carga incremental | Filtro por data de atualização, estado lido das pastas da landing | [ADR-009](docs/adr/ADR-009-carga-incremental.md) |
| Limitações e produção | 10 lacunas conhecidas, plano e política de retenção | [ADR-010](docs/adr/ADR-010-limitacoes-e-roteiro-para-producao.md) |
| Idempotência | Um `MERGE` por lote; a prova roda como teste com Delta local, no GitHub Actions | [ADR-011](docs/adr/ADR-011-idempotencia-provada-por-teste.md) |
| Carga incremental da Silver | Streaming `availableNow` com checkpoint, métricas por lote em `ops.silver_lotes` | [ADR-012](docs/adr/ADR-012-carga-incremental-da-silver.md) |

## Mapa de evidências

Onde ver cada requisito da entrega:

| Requisito | Onde ver | Resultado |
| --- | --- | --- |
| Catálogo, schemas e volumes | [`00_setup`](notebooks/00_setup.ipynb), [ADR-002](docs/adr/ADR-002-estrutura-do-catalogo.md) | Criados pelo notebook, de forma idempotente |
| Extração conferida com a API | [`01_extracao_landing`](notebooks/01_extracao_landing.ipynb), [evidências](docs/evidencias.md) | Cada ano confere com o `totalCount`; nada é gravado se divergir |
| Bronze parametrizada | [`02_bronze_estudos`](notebooks/02_bronze_estudos.ipynb), [ADR-004](docs/adr/ADR-004-bronze-autoloader.md) | Landing = Bronze (3.776 registros) |
| Silver: contrato, carga incremental e idempotência | [`03_silver_estudos`](notebooks/03_silver_estudos.ipynb), [teste de idempotência](tests/test_idempotencia_merge.py), [ADR-011](docs/adr/ADR-011-idempotencia-provada-por-teste.md), [ADR-012](docs/adr/ADR-012-carga-incremental-da-silver.md) | 3.759 estudos; lê só o que a Bronze recebeu de novo; um `MERGE` por lote; repetir a carga altera 0 linhas (provado por teste, a cada push) |
| Qualidade de dados | [Regras e contagens](docs/qualidade-de-dados.md) | 10 regras, 0 violações na fatia real |
| Gold | [`04_gold`](notebooks/04_gold.ipynb), [ADR-006](docs/adr/ADR-006-gold.md) | 10 tabelas, soma igual à da Silver |
| Job no bundle | [`databricks.yml`](databricks.yml), [ADR-008](docs/adr/ADR-008-job-e-bundle.md) | 3 execuções verdes (Run now e CLI) |
| Segredos | [Verificação de segredos](docs/evidencias.md#verificação-de-segredos) | Nenhum em 14 commits |
| Como replicar | [Passo a passo](docs/como-executar.md) | Mac, Linux e Windows |

## Como executar

Passo a passo completo, com o resultado esperado de cada comando, a instalação para Windows e Linux e os erros comuns: **[docs/como-executar.md](docs/como-executar.md)**. Em resumo, com a CLI do Databricks instalada:

```bash
git clone https://github.com/luiz-data/lakehouse-ensaios-clinicos.git
cd lakehouse-ensaios-clinicos
databricks auth login --host https://SEU-WORKSPACE.cloud.databricks.com --profile free
databricks bundle validate -t dev -p free
databricks bundle deploy -t dev -p free
databricks bundle run pipeline_ensaios_clinicos -t dev -p free
```

## Limitações

Não é um sistema de produção. O que falta, em ordem de gravidade, está na [ADR-010](docs/adr/ADR-010-limitacoes-e-roteiro-para-producao.md). Os pontos principais: a versão é só uma data, um registro ruim trava a carga (não há quarentena), o projeto carrega uma condição só (a chave `nct_id` não suporta duas) e não há alerta nem agendamento. A carga **a partir do vazio** pelo Job não foi repetida: foi validada camada por camada, e o Job rodou três vezes sobre o ambiente já carregado ([ADR-008](docs/adr/ADR-008-job-e-bundle.md)).

## Estrutura do repositório

```
README.md
databricks.yml        Job e deploy (bundle), alvo dev
notebooks/            00_setup, 01_extracao_landing, 02_bronze_estudos,
                      03_silver_estudos, 03_silver_estudos_paises_intervencoes, 04_gold
docs/                 como-executar, qualidade-de-dados, evidencias e adr/ (11 decisões)
tests/                testes locais (Spark, API simulada e Delta local)
.github/workflows/    testes automáticos a cada push (GitHub Actions)
```

## Fonte dos dados

Dados do ClinicalTrials.gov, U.S. National Library of Medicine. Confira os [termos de uso](https://clinicaltrials.gov/about-site/terms-conditions) da fonte antes de reutilizar os dados.
