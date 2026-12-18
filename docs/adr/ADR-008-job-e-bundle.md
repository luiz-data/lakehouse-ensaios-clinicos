# ADR-008 — Job e bundle: orquestração e replicabilidade

**Status:** aceito (Etapa 6) · **Data:** 09/12/2026

## Contexto
Até aqui cada notebook foi executado à mão, em ordem. Isso prova que cada camada funciona, mas não prova que o projeto roda sozinho nem que outra pessoa consegue reproduzi-lo.

## Decisões

| Item | Decisão | Por quê |
|---|---|---|
| Orquestração | Um Job com 6 tarefas: `setup` → `extracao_landing` → `bronze_estudos` → `silver_estudos` → `silver_paises_intervencoes` → `gold` | A ordem deixa de depender de quem executa; falhou uma, as seguintes não rodam |
| Dependências | `depends_on` explícito. `silver_paises_intervencoes` depende de `silver_estudos` (regra F1 confere contra ela) e a `gold` depende das duas | A dependência real é de dados, e o Job a registra |
| Parâmetros | `condicao`, `ano_inicial` e `ano_final` no Job, repassados às tarefas por `base_parameters` | Um lugar só para mudar a fatia; os notebooks seguem funcionando sozinhos com os valores padrão dos widgets |
| Extração | Uma tarefa que roda o intervalo de anos (ADR-003) | Mais simples e respeita a pausa de 1 s entre chamadas da API. Uma tarefa por ano ficaria como evolução |
| Computação | Serverless, sem configuração | É a única opção do Free Edition |
| Execuções simultâneas | `max_concurrent_runs: 1` | Duas execuções ao mesmo tempo gravariam nas mesmas tabelas |
| Bundle | `databricks.yml` na raiz, alvo `dev`. Sem endereço de workspace nem credencial no arquivo | O endereço e o login ficam no perfil da CLI, fora do Git |
| Prova de execução | Três execuções verdes do Job sobre o ambiente já carregado, em modo incremental: duas pela tela (**Run now**) e a terceira pela CLI (`databricks bundle run`), para mostrar `MERGE` em 0. A carga a partir do vazio foi validada camada por camada e **não** foi repetida pelo Job | Apagar tabelas e landing para refazer tudo tem custo e risco (perder dados se a API falhar no meio) e não é exigido. Quem clona o projeto parte de um workspace vazio, e o `00_setup` cria o que falta. Decisão registrada como limitação no README e na ADR-010 |

## Depois da etapa 1b
O `00_setup` passa a criar também o schema `ops` e a tabela `ops.silver_lotes` ([ADR-012](ADR-012-carga-incremental-da-silver.md)). As duas Silvers criam um checkpoint na primeira execução depois da mudança, então essa execução lê a Bronze inteira uma vez (sem alterar dados). As seguintes mostram `Lotes processados: 0` quando a Bronze não recebeu nada.

## Limitações
- O Free Edition permite no máximo 5 tarefas simultâneas por conta. O Job é sequencial, então não chega perto.
- Sem agendamento: o projeto é de portfólio e a execução é manual.
- Sem tentativas automáticas no Job (`max_retries`): a extração já tem o seu próprio retry com backoff, e uma falha de qualidade não melhora ao repetir.
- Notebooks `.ipynb` como tarefas do bundle funcionaram na execução real no Databricks (duas execuções verdes em 09/12/2026).
