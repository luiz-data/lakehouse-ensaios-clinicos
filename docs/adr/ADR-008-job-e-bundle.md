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
| Prova de "do zero" | Depois da primeira execução verde, apagar as tabelas e a landing e rodar o Job inteiro de novo | Mostra que o Job não depende do estado que ficou das execuções manuais |

## Limitações
- O Free Edition permite no máximo 5 tarefas simultâneas por conta. O Job é sequencial, então não chega perto.
- Sem agendamento: o projeto é de portfólio e a execução é manual.
- Sem tentativas automáticas no Job (`max_retries`): a extração já tem o seu próprio retry com backoff, e uma falha de qualidade não melhora ao repetir.
- O uso de notebooks `.ipynb` em tarefas do bundle foi validado só na execução real no Databricks.
