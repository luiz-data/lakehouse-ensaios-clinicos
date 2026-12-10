# Lakehouse Ensaios Clínicos

Pipeline de engenharia de dados de ponta a ponta no **Databricks Free Edition**: da API pública do ClinicalTrials.gov até 10 tabelas Gold que respondem perguntas de negócio, orquestrado por um Job versionado em bundle (`databricks.yml`).

**Em números:** 3.759 estudos de diabetes tipo 2 (2020 a 2025) · 4 camadas · 14 tabelas (Bronze 1, Silver 3, Gold 10) · 6 tarefas no Job · 0 segredos no repositório.

**Para rodar:** conta gratuita, 3 partes (preparar, implantar, executar) e cerca de 5 minutos de execução. Veja [Como executar](#como-executar).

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
flowchart TB
    API["<b>ClinicalTrials.gov</b><br/>API v2"]
    JOB["<b>Job pipeline-ensaios-clinicos</b><br/>definido em databricks.yml"]

    subgraph UC["Catálogo ensaios_clinicos (Unity Catalog)"]
        LAND["<b>Landing</b><br/>JSON bruto em volume<br/>pastas imutáveis"]
        BRZ["<b>Bronze</b><br/>estudos_type_2_diabetes"]
        SLV["<b>Silver</b><br/>estudos<br/>MERGE por nct_id<br/>regras R1 a R5"]
        SLVF["<b>Silver filhas</b><br/>estudos_paises<br/>estudos_intervencoes<br/>MERGE com trava de 5%<br/>regras F1 a F4"]
        GLD["<b>Gold</b><br/>10 tabelas<br/>soma conferida com a Silver"]
    end

    API -->|"extração por ano<br/>conferida com totalCount"| LAND
    LAND -->|"Auto Loader"| BRZ
    BRZ --> SLV
    BRZ --> SLVF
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

Ordem das tarefas do Job (dependência de dados, não só de tempo):

```mermaid
flowchart LR
    A["1. setup"] --> B["2. extracao_landing"] --> C["3. bronze_estudos"] --> D["4. silver_estudos"] --> E["5. silver_paises_intervencoes"] --> F["6. gold"]
    D -. "gold também depende da 4" .-> F

    classDef tarefa fill:#e6f0fa,stroke:#2b6cb0,color:#1a202c
    class A,B,C,D,E,F tarefa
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
| Limitações e roteiro para produção | Não alterar código na entrega; registrar as 10 lacunas, o plano e a política de retenção | [ADR-010](docs/adr/ADR-010-limitacoes-e-roteiro-para-producao.md) |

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

Pré-requisitos: conta [Databricks Free Edition](https://www.databricks.com/learn/free-edition), Git e o Terminal do computador. Não precisa de chave de API.

O processo tem **3 partes**. As partes 1 e 2 são feitas uma vez; a parte 3 é a que você repete sempre que quiser rodar o pipeline.

| Parte | O que faz | Quando |
| --- | --- | --- |
| [1. Preparar o computador](#parte-1-preparar-o-computador) | Instala a CLI, baixa o projeto e entra na sua conta | Uma vez |
| [2. Implantar no seu workspace](#parte-2-implantar-no-seu-workspace) | Valida o `databricks.yml` e cria o Job | Uma vez por workspace |
| [3. Executar e conferir](#parte-3-executar-e-conferir) | Roda o Job e confere os resultados | Toda vez |

Todos os comandos abaixo estão **um por bloco**, para você copiar e colar um de cada vez.

### Parte 1. Preparar o computador

**1.1. Registrar o repositório oficial da Databricks no Homebrew** (Mac ou Linux com Homebrew; para Windows ou Linux sem Homebrew, veja as alternativas depois do passo 1.4):

```bash
brew tap databricks/tap
```

**1.2. Confiar nesse repositório.** Versões novas do Homebrew (a partir da 6.0.0) exigem esta confirmação. Se o terminal responder que o comando `trust` não existe, seu Homebrew é mais antigo: **pule este passo** e siga para o 1.3.

```bash
brew trust databricks/tap
```

**1.3. Instalar a CLI:**

```bash
brew install databricks
```

**1.4. Conferir a instalação:**

```bash
databricks --version
```

> **Esperado:** uma versão, como `Databricks CLI v1.30.0`.

<details>
<summary><b>Alternativas ao Homebrew: Windows e Linux</b> (substituem os passos 1.1 a 1.3; depois, volte ao 1.4 e siga em frente)</summary>

**Windows, com WinGet** (costuma já vir no Windows 10 e 11 atualizados). Abra o **Prompt de Comando** ou o PowerShell:

```bash
winget search databricks
```

```bash
winget install Databricks.DatabricksCLI
```

Feche e abra o Prompt de Comando de novo, para o Windows reconhecer o comando `databricks`.

**Windows, com Chocolatey** (a documentação da Databricks marca esta opção como experimental):

```bash
choco install databricks-cli
```

**Windows, com WSL, ou Linux sem Homebrew.** Precisa de `curl` e `zip` instalados. No terminal do WSL ou do Linux:

```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
```

Esse script é o instalador oficial da Databricks. Se o terminal avisar que não pode gravar em `/usr/local/bin`, rode o mesmo comando com `sudo` na frente do `sh`, ou seja `... | sudo sh`.

**Conferir em qualquer um deles:**

```bash
databricks --version
```

**Passo a passo completo no Windows**

Use o **PowerShell** (menu Iniciar, digite `PowerShell`). Os comandos `databricks ...` das partes 2 e 3 são **iguais** em Mac, Linux e Windows. Só a Parte 1 muda.

**W1. Conferir se o Git está instalado:**

```bash
git --version
```

Se aparecer uma versão, vá para o W3. Se o comando não for reconhecido, siga o W2.

**W2. Instalar o Git** (só se faltar). Depois, feche e abra o PowerShell:

```bash
winget install --id Git.Git -e --source winget
```

**W3. Instalar a CLI da Databricks.** Use uma das opções acima (WinGet, Chocolatey ou WSL). Com o WinGet:

```bash
winget install Databricks.DatabricksCLI
```

Feche e abra o PowerShell de novo e confira:

```bash
databricks --version
```

**W4. Baixar o projeto e entrar na pasta**, com os mesmos comandos dos passos 1.5 e 1.6:

```bash
git clone https://github.com/luiz-data/lakehouse-ensaios-clinicos.git
```

```bash
cd lakehouse-ensaios-clinicos
```

**W5. Conferir a pasta.** No PowerShell, `ls` funciona; no Prompt de Comando, use `dir`:

```bash
ls
```

> **Esperado:** `databricks.yml`, `docs`, `notebooks`, `tests` e `README.md`.

**W6. Entrar na sua conta**, com o comando do passo 1.8. O perfil fica em `%USERPROFILE%\.databrickscfg`, no seu computador, fora do projeto:

```bash
databricks auth login --host https://SEU-WORKSPACE.cloud.databricks.com --profile free
```

**W7. Conferir o login**, como no passo 1.9:

```bash
databricks auth profiles
```

Depois, siga para a **Parte 2** sem mudar nenhum comando.

</details>

**1.5. Baixar o projeto:**

```bash
git clone https://github.com/luiz-data/lakehouse-ensaios-clinicos.git
```

**1.6. Entrar na pasta do projeto.** Os comandos das partes 2 e 3 só funcionam **dentro desta pasta**, onde está o `databricks.yml`:

```bash
cd lakehouse-ensaios-clinicos
```

**1.7. Conferir que está no lugar certo:**

```bash
ls
```

> **Esperado:** a lista traz `databricks.yml`, `docs`, `notebooks`, `tests` e `README.md`.

**1.8. Entrar na sua conta.** Este comando liga a CLI ao **seu** workspace. O endereço dele vai no parâmetro `--host`:

```bash
databricks auth login --host https://SEU-WORKSPACE.cloud.databricks.com --profile free
```

*Como descobrir o endereço do seu workspace:*
1. Abra o Databricks no navegador e entre na sua conta.
2. Olhe a **barra de endereço**. Ela mostra algo como `https://dbc-xxxxxxxx-xxxx.cloud.databricks.com/...`.
3. Copie **só até `.cloud.databricks.com`** e descarte o que vem depois (como `/?o=...` ou `/compute`). Esse trecho vai no lugar de `https://SEU-WORKSPACE.cloud.databricks.com`.

*O que o comando faz:* o navegador abre para você autorizar o acesso. A CLI então grava o endereço e a autorização em um **perfil** chamado `free`, no arquivo `~/.databrickscfg` do seu computador (no Windows, `%USERPROFILE%\.databrickscfg`). Os comandos das partes 2 e 3 usam esse perfil com `-p free`. O endereço do workspace e a autorização **nunca entram no repositório**: o `databricks.yml` não tem host nem credencial.

**1.9. Conferir o login:**

```bash
databricks auth profiles
```

> **Esperado:** o perfil `free` aparece com `Valid: YES`.

<details>
<summary><b>Erros comuns da Parte 1</b></summary>

| Sintoma | Causa provável | O que fazer |
| --- | --- | --- |
| `command not found: databricks` | CLI não instalada | Refazer 1.1 a 1.4 |
| `Refusing to load formula ... untrusted tap` | Homebrew exige confiar no repositório | Rodar o comando 1.2 e repetir o 1.3 |
| `destination path ... already exists` | A pasta do projeto já existe | Entrar nela com o 1.6 em vez de clonar de novo |
| Perfil com `Valid: NO` | Login vencido | Repetir o 1.8 |

</details>

### Parte 2. Implantar no seu workspace

Agora o projeto lê o `databricks.yml` e cria o Job no seu Databricks. Nada roda ainda.

**2.1. Validar o bundle.** O comando lê o `databricks.yml` e aponta erros antes de criar qualquer coisa:

```bash
databricks bundle validate -t dev -p free
```

> **Esperado:** `Validation OK!`, com o nome do bundle e o alvo `dev`.

**2.2. Implantar.** Cria o Job `pipeline-ensaios-clinicos` no seu workspace:

```bash
databricks bundle deploy -t dev -p free
```

> **Esperado:** `Resources: 1 created`.

**2.3. Conferir no Databricks.** Abra **Jobs & Pipelines** e procure `[dev seu-usuario] pipeline-ensaios-clinicos`.

> **Esperado:** 6 tarefas (`setup`, `extracao_landing`, `bronze_estudos`, `silver_estudos`, `silver_paises_intervencoes`, `gold`) e 4 parâmetros.

<details>
<summary><b>Erros comuns da Parte 2</b></summary>

| Sintoma | Causa provável | O que fazer |
| --- | --- | --- |
| `unable to locate bundle root` | Comando fora da pasta do projeto | Voltar à pasta com `cd` (passo 1.6) |
| Erro de autenticação | Login vencido | Repetir o 1.8 |
| Nenhum Job novo na tela | Deploy não terminou ou outro workspace | Rodar o 2.2 de novo e conferir o `--host` do 1.8 |

</details>

### Parte 3. Executar e conferir

**3.1. Executar o Job.** Pelo Databricks, abra o Job e clique em **Run now**. Ou, pela CLI:

```bash
databricks bundle run pipeline_ensaios_clinicos -t dev -p free
```

> **Esperado:** as 6 tarefas verdes em cerca de 5 minutos. Num workspace novo, a primeira execução faz a carga completa sozinha.
>
> Pela CLI, o Terminal mostra o link do run e termina com `TERMINATED SUCCESS`. As seções `Output:` de cada tarefa aparecem **vazias**, e isso é normal: a CLI só informa o estado. Os resumos e as conferências ficam na saída de cada tarefa no Databricks (passo 3.3).

**3.2. Executar uma segunda vez** (opcional, mas é o que prova a idempotência). Repita o 3.1.

> **Esperado:** nada novo na API e `MERGE` alterando 0 linhas.

**3.3. Ler os resumos.** No Job, abra uma tarefa e depois a saída do notebook. Cada camada mostra o seu resumo e as conferências.

> **Esperado:** `Confere: True` na Bronze e na Silver, e `Tabelas publicadas: 10 de 10` na Gold.

**3.4. Consultar uma tabela Gold.** No **SQL Editor** do Databricks:

```sql
SELECT * FROM ensaios_clinicos.gold.estudos_por_ano_tipo ORDER BY 1;
```

> **Esperado:** estudos por ano e tipo, somando em torno de 3,7 mil estudos. O número exato pode variar um pouco, porque a API é atualizada (na execução do autor, a soma foi 3.759).

**Parâmetros do Job.** Padrão: `condicao = type 2 diabetes`, `ano_inicial = 2020`, `ano_final = 2025`, `modo = incremental` (ou `completa`). Para mudar, use **Run now with different parameters** ou, no deploy, `--var`. Mudar a condição cria outra pasta na landing e outra tabela Bronze, mas a `silver.estudos` tem só o `nct_id` como chave: **hoje o projeto carrega uma condição**, e carregar uma segunda exigiria mudar a chave (veja [ADR-010](docs/adr/ADR-010-limitacoes-e-roteiro-para-producao.md)).

<details>
<summary><b>Erros comuns da Parte 3</b></summary>

| Sintoma | Causa provável | O que fazer |
| --- | --- | --- |
| Tarefa vermelha | Regra de qualidade que falha de propósito, ou erro de rede | Ler a saída da tarefa; as tarefas seguintes não rodam |
| Extração com `PULADO` | O ano já foi extraído hoje (UTC) | É esperado; as mudanças do resto do dia entram na próxima execução |
| Extração com `SEM_ALTERACAO` | A API não tem estudos novos desde a última extração | É esperado; nada é gravado |

</details>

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
| Job | Três execuções verdes, 6 de 6 tarefas em cada, serverless (5m 2s, 4m 1s e 5m 3s). As duas primeiras foram iniciadas pela tela (**Run now**) e a terceira pela CLI, com `databricks bundle run`, que terminou em `TERMINATED SUCCESS` |

## Limitações e roteiro para produção

O projeto é idempotente, conferido camada por camada e roda por um Job do bundle. Não é um sistema de produção. O que falta, em ordem de gravidade (detalhes, riscos e correções na [ADR-010](docs/adr/ADR-010-limitacoes-e-roteiro-para-producao.md)):

| # | Lacuna | Correção planejada |
| --- | --- | --- |
| 1 | Mudança de campo na API passa em silêncio (campo ausente vira nulo) | Conferir os campos esperados antes do `MERGE` |
| 2 | Versão só por data: dois updates no mesmo dia contam como um | Hash do conteúdo na Silver |
| 3 | Sem alerta nem agendamento | Notificação de falha e agendamento no bundle |
| 4 | Métricas só impressas nos notebooks | Tabela de execuções no schema `ops` |
| 5 | A Silver relê a Bronze inteira, e o `DELETE` das filhas depende disso | Leitura incremental, com outra estratégia para remoções |
| 6 | Estudos removidos da API não são detectados | Reconciliação periódica com a lista completa de identificadores |
| 7 | Regras de falha sem quarentena | Tabela de rejeitados |
| 8 | Só o alvo `dev`; testes locais não rodam sozinhos | GitHub Actions e alvo `prod` |
| 9 | Lógica repetida entre notebooks | Biblioteca compartilhada |
| 10 | Sem política de retenção da landing | Política descrita na ADR-010 |

Outros pontos conhecidos:
- **Chave `nct_id`:** o projeto carrega **uma condição**. A `silver.estudos` não tem a condição na chave, então carregar uma segunda condição pode sobrescrever estudos da primeira.
- **No mesmo dia UTC**, anos já extraídos aparecem como `PULADO`; as mudanças do resto do dia entram na próxima execução, graças à margem de 1 dia.
- **A carga a partir do vazio pelo Job** não foi executada de ponta a ponta: foi validada camada por camada e, depois, o Job rodou duas vezes sobre o ambiente carregado. A criação do catálogo, dos schemas e dos volumes a partir do zero é feita pelo `00_setup`.
- **Free Edition:** uso não comercial, sem SLA e com cota diária de computação serverless. Este projeto não representa produção.

## Estrutura do repositório

```
README.md
databricks.yml        Job e deploy (bundle), alvo dev
notebooks/            00_setup, 01_extracao_landing, 02_bronze_estudos,
                      03_silver_estudos, 03_silver_estudos_paises_intervencoes, 04_gold
docs/adr/             10 decisões de arquitetura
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
