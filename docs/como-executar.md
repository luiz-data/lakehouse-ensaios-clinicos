# Como executar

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

> **Esperado:** nada novo na API e, nos resumos das duas Silvers, `Lotes processados: 0` e a frase `Nada novo na Bronze desde a última carga`, porque a Silver lê só o que a Bronze recebeu de novo. (A prova formal de idempotência roda como teste: veja as [ADR-011](adr/ADR-011-idempotencia-provada-por-teste.md) e [ADR-012](adr/ADR-012-carga-incremental-da-silver.md).)
>
> **Na primeira execução** (ou depois de apagar um checkpoint), a Silver lê a Bronze inteira uma vez e mostra `Lotes processados: 1` ou mais. Sobre um ambiente já carregado, o `MERGE` mostra `0 / 0 / 0`.

**3.3. Ler os resumos.** No Job, abra uma tarefa e depois a saída do notebook. Cada camada mostra o seu resumo e as conferências.

> **Esperado:** `Confere: True` na Bronze, `Unicidade (linhas = nct_id): True` na Silver e `Tabelas publicadas: 10 de 10` na Gold.

**3.4. Consultar uma tabela Gold.** No **SQL Editor** do Databricks:

```sql
SELECT * FROM ensaios_clinicos.gold.estudos_por_ano_tipo ORDER BY 1;
```

> **Esperado:** estudos por ano e tipo, somando em torno de 3,7 mil estudos. O número exato pode variar um pouco, porque a API é atualizada (na execução do autor, a soma foi 3.759).

**Parâmetros do Job.** Padrão: `condicao = type 2 diabetes`, `ano_inicial = 2020`, `ano_final = 2025`, `modo = incremental` (ou `completa`). Para mudar, use **Run now with different parameters** ou, no deploy, `--var`. Mudar a condição cria outra pasta na landing e outra tabela Bronze, mas a `silver.estudos` tem só o `nct_id` como chave: **hoje o projeto carrega uma condição**, e carregar uma segunda exigiria mudar a chave (veja [ADR-010](adr/ADR-010-limitacoes-e-roteiro-para-producao.md)).

<details>
<summary><b>Erros comuns da Parte 3</b></summary>

| Sintoma | Causa provável | O que fazer |
| --- | --- | --- |
| Tarefa vermelha | Regra de qualidade que falha de propósito, ou erro de rede | Ler a saída da tarefa; as tarefas seguintes não rodam |
| Extração com `PULADO` | O ano já foi extraído hoje (UTC) | É esperado; as mudanças do resto do dia entram na próxima execução |
| Extração com `SEM_ALTERACAO` | A API não tem estudos novos desde a última extração | É esperado; nada é gravado |
| Silver falha com `Qualidade: regras que falham o Job violadas` | Um lote tem registro que viola R1, R2, R5, F1 ou F5 | Ler a regra e a contagem na saída (e no log `ops.silver_lotes`). O lote é repetido a cada execução até o dado ser resolvido |
| Silver falha com `tabela de log ... não existe` | O `00_setup` ainda não criou `ops.silver_lotes` | Rodar o Job inteiro (o setup é a primeira tarefa) ou o notebook `00_setup` |
| Silver falha com erro de leitura da Bronze por atualização ou exclusão | Alguém alterou linhas da Bronze (ela tem que ser só de acréscimo) | Apagar o checkpoint da Silver (`bronze/checkpoints/silver_*`) e rodar de novo ([ADR-012](adr/ADR-012-carga-incremental-da-silver.md)) |

</details>

Para rodar os **testes locais** (sem conta nem internet), veja [`tests/LEIA-ME.md`](../tests/LEIA-ME.md).

---
Voltar ao [README](../README.md)
