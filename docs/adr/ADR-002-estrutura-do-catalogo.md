# ADR-002: Estrutura do catálogo e posição do volume

- **Status:** aceito
- **Data:** 2026-12-07

## Contexto

O projeto exige um catálogo próprio no Unity Catalog, com os schemas `bronze`, `silver` e `gold` e um volume `landing`. Um volume precisa ficar dentro de um schema, então é preciso escolher onde.

## Decisão

- Catálogo: `ensaios_clinicos`.
- Schemas de dados: `bronze`, `silver`, `gold`.
- Schema `landing`, só para o volume `landing`. Caminho do volume: `/Volumes/ensaios_clinicos/landing/landing`.

## Motivo

Separar o dado bruto recebido (arquivos) das tabelas. A landing preserva o que a fonte entregou, e as tabelas Delta nascem na Bronze.

## Alternativa

Volume `landing` dentro do schema `bronze`: caminho mais curto (`/Volumes/ensaios_clinicos/bronze/landing`), sem um quarto schema. Descartada porque misturaria arquivos e tabelas no mesmo schema.

## Custos aceitos

- Um schema a mais do que o mínimo pedido.
- O caminho repete o nome (`landing/landing`). Para não digitar o caminho em vários lugares, os notebooks o recebem por parâmetro ou o montam a partir de uma constante.
- O schema `default`, criado automaticamente, não é usado.

## Quando revisar

Se o projeto crescer para várias fontes: então a landing pode ganhar uma pasta por fonte, mantendo o mesmo volume.
