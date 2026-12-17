# ADR-010 — Limitações conhecidas e roteiro para produção

**Status:** aceito (Etapa 7) · **Data:** 10/12/2026

## Contexto
O pipeline atende o escopo de um projeto de portfólio: é idempotente, conferido camada por camada e roda por um Job no bundle. Esta ADR registra o que **não** foi feito para levá-lo à produção, em ordem de gravidade, e o que seria feito em cada caso. Nenhum item foi implementado aqui, de propósito: mudar notebooks ou o Job depois da execução verde invalidaria as evidências da entrega.

## Decisão
Não alterar código nesta etapa. Registrar as lacunas, o risco de cada uma e a correção planejada. Os itens 1, 3, 4 e 8 são os primeiros a implementar.

## Lacunas e plano

| # | Lacuna | Risco em produção | Correção planejada |
|---|---|---|---|
| 1 | **Mudança de campo na API passa em silêncio.** As funções que leem o JSON devolvem nulo quando um campo não existe (`existe_campo`/`campo`). Se a API renomear um campo, a Silver recebe nulos e nenhuma regra falha | Dado errado com pipeline verde | Conferir, antes do `MERGE`, se cada campo esperado existe na Bronze. Falhar se um campo sumir **por completo**; nulo em algumas linhas continua normal |
| 2 | **Versão só por data.** Dois updates do mesmo estudo no mesmo dia: o segundo é perdido | Perda silenciosa de atualização | Coluna com hash do conteúdo, e o `MERGE` também atualiza quando a data é igual e o hash difere. Exige recriar a Silver |
| 3 | **Sem alerta nem agendamento** | Falha que ninguém vê | `email_notifications` e `schedule` no `databricks.yml` (agendamento pausado), com o endereço como variável, nunca no arquivo |
| 4 | **Métricas só impressas nos notebooks** | Sem histórico, tendência nem auditoria | Schema `ops` com uma tabela de execuções: run, tarefa, contagens, violações por regra, duração |
| 5 | **A Silver lê a Bronze inteira**, e o `DELETE` das filhas só é seguro por isso | Acoplamento escondido: otimizar a leitura quebra a regra sem aviso | Leitura incremental da Bronze (CDF ou `_ingested_at`), desligando o `DELETE` e usando outra estratégia para remoções |
| 6 | **Estudos removidos da API não são detectados** pelo modo incremental | A Silver acumula estudos que já não existem na fonte | Reconciliação periódica: lista completa de identificadores da API contra a Silver, com coluna `removido_da_fonte` |
| 7 | **Regras de falha sem quarentena.** Um registro ruim derruba o Job | Um erro pontual bloqueia todo o pipeline | Tabela de rejeitados e continuação do Job para as regras R1, R2, R5 e F1 |
| 8 | **Só existe o alvo `dev`; os testes locais não rodam sozinhos** | Nada impede subir uma mudança que quebra | GitHub Actions rodando os testes locais a cada push (**feito**, [ADR-011](ADR-011-idempotencia-provada-por-teste.md)); falta o alvo `prod` |
| 9 | **Lógica repetida entre notebooks** | Corrigir um erro exige lembrar de todos os lugares | Biblioteca compartilhada (pacote Python) usada pelos notebooks |
| 10 | **Sem política de retenção** da landing | Custo de armazenamento a longo prazo | Veja a seção abaixo |

## Chave `nct_id` e mais de uma condição
O Job aceita o parâmetro `condicao`, e cada condição ganha a própria pasta na landing e a própria tabela Bronze. Mas a `silver.estudos` tem `nct_id` como chave, **sem** a condição. Um estudo que apareça em duas condições ficaria com uma linha só, com a `condicao` da versão mais nova, e a carga da segunda condição poderia sobrescrever a primeira.

**Hoje há uma condição**, então o risco não se concretiza. Para carregar uma segunda condição seria preciso mudar a chave da Silver para `(nct_id, condicao)` ou manter uma Silver por condição, e rever o `DELETE` das tabelas filhas, que já filtra por `condicao` (ADR-007). A mudança de chave é um redesenho e **não** foi feita.

## Retenção da landing
**Hoje:** nada é apagado. Cada extração é uma pasta imutável (ADR-003), e a Bronze guarda uma linha por arquivo. Com o volume deste projeto (a incremental de 6 anos baixou 0,57 MB), isso é irrelevante.

**Política recomendada para produção (não implementada):**
- Manter na landing as extrações dos últimos 90 dias, mais a carga completa mais antiga como base de reprocessamento.
- Antes de expurgar, exportar as pastas antigas para um armazenamento de arquivamento, para poder refazer a Bronze.
- Nunca apagar uma pasta de landing sem apagar o checkpoint correspondente da Bronze. Os dois andam juntos, porque o Auto Loader lembra os arquivos já lidos.
- Na Silver e na Gold, a retenção do histórico fica por conta do Delta (`VACUUM`, que mantém 7 dias por padrão, e a retenção do Change Data Feed).

## Consequências
- A entrega mantém exatamente o que foi executado e provado nas duas execuções verdes do Job.
- O roteiro dá a ordem de implementação: 1, 3, 4 e 8, e depois 2, 5, 6, 7 e 9.
