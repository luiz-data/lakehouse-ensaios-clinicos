# ADR-001: Fonte de dados e fatia

- **Status:** aceito
- **Data:** 2026-12-07

## Contexto

O projeto final exige uma API pública em JSON, com volume de milhares de registros, um jeito natural de fatiar, id estável para a chave do `MERGE` e, se possível, um campo de última atualização como versão. USGS e EMSC não são aceitos.

## Decisão

- **Fonte:** ClinicalTrials.gov API v2 (`https://clinicaltrials.gov/api/v2/studies`), do NLM/NIH. Sem chave.
- **Fatia (parâmetros da Bronze):** `condicao` = `type 2 diabetes` e `ano` = ano da primeira publicação do estudo (`StudyFirstPostDate`), de 2020 a 2025. Uma execução extrai um ano.
- **Chave:** `nctId`. **Versão:** `lastUpdatePostDate` (decisão detalhada no ADR de Silver).

## Por que essa fatia

- O ano de primeira publicação **não muda** quando o estudo é revisado. Se a fatia fosse o ano da última atualização, o estudo trocaria de pasta a cada revisão e geraria duplicidade na landing.
- Diabetes tipo 2 tem 12.135 estudos no total, então precisa ser fatiado por ano. Cada ano tem cerca de 600 estudos (2021: 570, 2022: 639, 2023: 619).

## Evidências (teste no Databricks Free Edition, 07/12/2026)

- HTTP 200, JSON, sem chave. Chaves de topo: `totalCount`, `studies`, `nextPageToken`.
- Paginação por cursor (`nextPageToken`) sem sobreposição entre páginas.
- Datas só com dia (exemplo: `2025-01-28`), sem hora.
- Contagens por condição: type 2 diabetes 12.135; hypertension 12.678; asthma 5.332; type 1 diabetes 4.701; multiple sclerosis 3.976; epilepsy 2.566; tuberculosis 1.685; dengue 322; chagas disease 87.

## Alternativas descartadas

- **Asma e tuberculose sem fatiamento por ano:** mais simples, mas o parâmetro de fatia perde sentido.
- **Dengue e doença de Chagas:** pequenas demais para a Gold ter conteúdo.
- **HIDR (OMS):** resposta em .xlsx, sem JSON documentado.
- **RNDS:** acesso por credenciamento e dados de pacientes.
- **Câmara dos Deputados e World Bank:** válidas, mas o tema saúde foi priorizado.

## Custos aceitos e riscos

- Volume estimado de cerca de 3,5 mil estudos (estimativa: ~600 por ano, 2020 a 2025), perto de 60 MB. Os anos 2020, 2024 e 2025 ainda não foram contados.
- A versão tem granularidade de dia: duas revisões no mesmo dia não se distinguem pela data.
- A API pode mudar de estrutura; a landing guarda o bruto para permitir reprocessar.

## Quando revisar

Se a contagem real das fatias fugir muito da estimativa, ou se a cota diária do Free Edition for atingida.
