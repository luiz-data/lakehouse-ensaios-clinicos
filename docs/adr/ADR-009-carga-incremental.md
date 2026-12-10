# ADR-009 — Carga incremental da extração

**Status:** aceito (Etapa 6) · **Data:** 09/12/2026

## Contexto
A extração baixava o ano inteiro a cada dia em que rodava, mesmo que quase nada tivesse mudado. Numa API que cobra por consulta, isso é custo à toa. A API do ClinicalTrials.gov aceita filtrar por data de atualização, o que permite pedir só o que mudou.

## Decisões

| Item | Decisão | Por quê |
|---|---|---|
| Filtro | `AREA[StudyFirstPostDate]RANGE[ano]` **e** `AREA[LastUpdatePostDate]RANGE[desde,MAX]` | Mantém o recorte por ano e pede só os estudos alterados. Validado com a API real em 09/12/2026: 639 estudos de 2022 sem o filtro de atualização e 7 alterados em dezembro |
| Modo | Widget `modo`: `incremental` (padrão) ou `completa` | O incremental poupa chamadas; a completa serve para refazer tudo se for preciso |
| Estado | A data da última extração vem das pastas da própria landing (`extraido_em` mais recente, não vazia), por ano | Sem tabela de controle para manter: o que está no disco é a verdade |
| Primeira carga | Sem extração anterior, o ano vira completo | Garante a base sobre a qual o incremental trabalha |
| Margem | `desde` = última extração menos 1 dia | As datas da API só têm dia, e um estudo alterado depois da extração do mesmo dia ficaria de fora. Repetidos não fazem mal, porque o `MERGE` da Silver só aplica versão mais nova |
| Sem alteração | Estado `SEM_ALTERACAO`: não grava pasta e não é erro | Pasta vazia confundiria a próxima leitura da última extração |
| Conferência | Continua valendo: o que foi baixado tem que bater com o `totalCount` da fatia filtrada. Nada é gravado se divergir | A prova de completude vale para o recorte pedido |
| Custo | Contador de chamadas (inclusive as repetidas), repetições e bytes, mostrado no resumo e salvo em `landing/_controle/` | Dá para ver quanto cada execução consumiu da API |
| Controle fora da Bronze | `_controle/` fica fora de `condicao=<slug>/`, que é o que o Auto Loader lê | Os JSONs de controle não entram na Bronze |

## Como as camadas seguintes lidam com isso
- **Bronze:** o Auto Loader lê só as pastas novas. As pastas incrementais trazem só os estudos alterados.
- **Silver:** a versão mais recente de cada estudo vence na deduplicação, e o `MERGE` atualiza só quando a versão sobe.
- **Gold:** recriada por inteiro, são agregações pequenas.

## Limitações
- Um estudo apagado do registro não aparece como alteração; ele continua na landing e na Silver. Para detectar remoções seria preciso comparar a lista completa de identificadores, o que seria a extração completa.
- A Silver ainda relê a Bronze inteira a cada execução (ADR-005). Ler só o que é novo na Bronze fica como próximo passo.
- Se a extração falhar no meio de vários anos, os anos já extraídos ficam gravados, e a próxima execução segue de onde parou: o ano que falhou volta ao incremental pela última extração dele.
- O modo `incremental` depende de a API manter o filtro `LastUpdatePostDate`.
