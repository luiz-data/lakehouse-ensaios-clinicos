# Lakehouse Ensaios Clínicos

Projeto final de engenharia de dados: da API pública do ClinicalTrials.gov até a camada Gold, no Databricks Free Edition.

> Status: em construção. Itens marcados como "a definir" serão preenchidos nas próximas etapas.

## API

- **Fonte:** ClinicalTrials.gov API v2 (NLM/NIH), `https://clinicaltrials.gov/api/v2/studies`.
- **Acesso:** público, JSON, sem chave de API.
- **Fatia:** condição `type 2 diabetes` × ano de primeira publicação do estudo (2020 a 2025).
- **Limites e paginação:** `pageSize` até 1000; paginação por cursor (`nextPageToken`).

## Pergunta de negócio

A definir (será respondida pelas tabelas da camada Gold).

## Desenho das camadas

```
API  ->  Landing (volume)  ->  Bronze (Auto Loader)  ->  Silver (MERGE)  ->  Gold (SQL)
```

| Camada | Onde | O que faz |
| --- | --- | --- |
| Landing | `/Volumes/ensaios_clinicos/landing/landing` | Guarda a resposta da API como veio, em pastas por condição e ano |
| Bronze | `ensaios_clinicos.bronze` | Ingestão com mínimo de transformação e colunas de auditoria |
| Silver | `ensaios_clinicos.silver` | Tabelas tipadas, com contrato, `MERGE` por chave e regras de qualidade |
| Gold | `ensaios_clinicos.gold` | Tabelas que respondem às perguntas de negócio |

## Decisões

| Tema | Decisão | Registro |
| --- | --- | --- |
| Fonte e fatia | ClinicalTrials.gov, diabetes tipo 2 por ano | [ADR-001](docs/adr/ADR-001-fonte-e-fatia.md) |
| Estrutura do catálogo | Schema `landing` próprio para o volume | [ADR-002](docs/adr/ADR-002-estrutura-do-catalogo.md) |
| Grão | A definir | |
| Chave | `nctId` (a confirmar na Silver) | |
| Versão | `lastUpdatePostDate` (coluna `data_atualizacao`, MERGE com `>`) | ADR-005 |
| Escopo | Todos os estudos da condição, sem filtro: 3758 (2992 INTERVENTIONAL e 766 OBSERVATIONAL) | ADR-005 |

## Estrutura do repositório

```
README.md
docs/adr/          decisões de arquitetura
notebooks/         notebooks por etapa
databricks.yml     Job e deploy (a criar)
```

## Etapas

- [x] 1. Fundação: catálogo, schemas, volume, ADRs
- [x] 2. Extração para a landing, conferida contra `totalCount`
- [x] 3. Bronze parametrizada
- [ ] 4. Silver com contrato, `MERGE` e regras de qualidade
- [ ] 5. Gold
- [ ] 6. Job no bundle, deploy e execução completa
- [ ] 7. README final e entrega

## Limites do ambiente

Databricks Free Edition: uso não comercial, sem SLA, serverless com cota diária. Este projeto é de portfólio e não representa produção.

## Fonte dos dados

Dados do ClinicalTrials.gov, U.S. National Library of Medicine. Confira os termos de uso da fonte antes de reutilizar os dados.
