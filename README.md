# 🎬 Pipeline de Dados TMDB → Databricks (Apache Airflow)

[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.7.1-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Executor](https://img.shields.io/badge/Executor-CeleryExecutor-017CEE)](#infraestrutura-docker)
[![Python](https://img.shields.io/badge/Python-TaskFlow%20API-3776AB?logo=python&logoColor=white)](dags/tmdb-databricks.py)
[![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog%20Volumes-FF3621?logo=databricks&logoColor=white)](#4-loading-volume-data)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Pipeline de Engenharia de Dados desenvolvido com **Apache Airflow (TaskFlow API)** em containers **Docker**, responsável por autenticar na **API v3 do TMDB (The Movie Database)**, extrair dados de filmes e gêneros, aplicar limpeza tabular com **Pandas** e carregar os datasets tratados em formato **NDJSON (Newline-Delimited JSON)** diretamente para **Volumes do Unity Catalog no Databricks Cloud**.

---

## 📸 Execução do Pipeline

![Execução da DAG dag_tmdb_databricks no Apache Airflow](assets/pipeline_execution.jpg)

> **Nota sobre a última execução registrada nos logs** (`run_id=manual__2026-11-29T20:25:56.557777+00:00`): todas as **6 tasks** distribuídas nos **4 TaskGroups** concluíram com status **`SUCCESS`** em aproximadamente **15 segundos** (`20:25:56` → `20:26:11 UTC`), entregando **19 gêneros** e **20 registros de filmes** (página 1) ao Unity Catalog do Databricks.

---

## 🧭 Arquitetura e Fluxo da DAG (`dag_tmdb_databricks`)

A DAG definida em [`dags/tmdb-databricks.py`](dags/tmdb-databricks.py) utiliza a sintaxe moderna do Airflow (`@dag`, `@task`, `TaskGroup`) e organiza o ETL em quatro etapas sequenciais com paralelismo interno na extração e no carregamento:

```mermaid
flowchart LR
    subgraph TG1["1. Authentification"]
        T1["authentication_TMDB<br/>(HTTP GET • Status 200)"]
    end

    subgraph TG2["2. Get-Data-Film"]
        T2["requests_genres<br/>(Trigger: ONE_SUCCESS)"]
        T3["request_film<br/>(Discover Movies)"]
    end

    subgraph TG3["3. Transformation-Data"]
        T4["dropped_column<br/>(Pandas DataFrame)"]
    end

    subgraph TG4["4. Loading-Volume-Data"]
        T5["subir_volume_genero<br/>(NDJSON → genres.json)"]
        T6["subir_volume_film<br/>(NDJSON → film.json)"]
    end

    T1 --> T2 & T3
    T2 --> T5
    T3 --> T4 --> T6
    TG1 --> TG2 --> TG3 --> TG4
```

### Detalhamento das Etapas

#### 1. `Authentification`
- **`authentication_TMDB`**:
  - Obtém a URL base através da Connection `url-authentication-TMDB` (`BaseHook.get_connection`) e a chave da API pela Variable `api-key-TMDB`.
  - Realiza uma requisição `GET` validando a conectividade e credencial na API do TMDB e retorna o `status_code` HTTP (ex.: `200`).

#### 2. `Get-Data-Film` *(execução paralela)*
- **`requests_genres`** (`trigger_rule=TriggerRule.ONE_SUCCESS`):
  - Consulta a Connection `url-genero` (`/3/genre/movie/list`) usando `api-key-TMDB` e retorna o JSON contendo a lista de gêneros (`genres`).
- **`request_film`**:
  - Consulta a Connection `url-movie-TMDB` (`/3/discover/movie`) usando `api-key-TMDB` e retorna o payload JSON com os filmes encontrados (`results`).

#### 3. `Transformation-Data`
- **`dropped_column`**:
  - Recebe o retorno de `request_film` via XCom e extrai a chave `results` para um `pandas.DataFrame`.
  - Remove colunas não utilizadas na camada analítica:
    - `adult`
    - `backdrop_path`
    - `poster_path`
    - `video`
  - Converte o DataFrame tratado em lista de registros (`df_film.to_dict(orient='records')`).

#### 4. `Loading-Volume-Data` *(execução paralela)*
- **`subir_volume_genero`**:
  - Lê a Connection `databricks` (`conn.host`) e a Variable `token-databricks`.
  - Converte os itens de `genres` para **NDJSON** (`json.dumps(item, ensure_ascii=False)` linha a linha, codificado em `UTF-8`).
  - Executa `requests.put` na **Databricks Files API** (`/api/2.0/fs/files/Volumes/tmdb/default/tmdb/genres.json`) com `Authorization: Bearer <token>` e `Content-Type: application/octet-stream`, validando o upload com `response.raise_for_status()`.
- **`subir_volume_film`**:
  - Serializa os registros transformados de filmes em **NDJSON** (`UTF-8`).
  - Executa `requests.put` para `/Volumes/tmdb/default/tmdb/film.json` via Databricks Files API, validando com `response.raise_for_status()`.

---

## 📊 Resumo da Última Execução (Logs)

Dados extraídos dos logs reais do worker `87ee32cf4a11` para o run `manual__2026-11-29T20:25:56.557777+00:00`:

| TaskGroup | Task ID | Início (UTC) | Término (UTC) | Resultado | Status |
| :--- | :--- | :---: | :---: | :--- | :---: |
| `Authentification` | `authentication_TMDB` | `20:25:59.574` | `20:26:00.149` | HTTP `200` | `SUCCESS` |
| `Get-Data-Film` | `request_film` | `20:26:03.103` | `20:26:04.009` | 20 filmes extraídos | `SUCCESS` |
| `Get-Data-Film` | `requests_genres` | `20:26:03.119` | `20:26:04.022` | 19 gêneros extraídos | `SUCCESS` |
| `Transformation-Data` | `dropped_column` | `20:26:07.048` | `20:26:07.249` | 4 colunas removidas | `SUCCESS` |
| `Loading-Volume-Data` | `subir_volume_film` | `20:26:09.889` | `20:26:10.981` | Upload `film.json` | `SUCCESS` |
| `Loading-Volume-Data` | `subir_volume_genero` | `20:26:09.887` | `20:26:11.027` | Upload `genres.json` | `SUCCESS` |

---

## 🐳 Infraestrutura Docker

O arquivo [`docker-compose.yaml`](docker-compose.yaml) provisiona o cluster local do **Apache Airflow 2.7.1** com `CeleryExecutor`:

| Serviço | Imagem / Função | Porta Exposta |
| :--- | :--- | :---: |
| `postgres` | `postgres:13` (Metadados do Airflow e Result Backend do Celery) | Interna |
| `redis` | `redis:latest` (Message Broker do Celery) | Interna (`6379`) |
| `airflow-init` | Inicialização/migração do banco e criação do usuário padrão | — |
| `airflow-webserver` | Interface Web do Airflow | `8082` → `8080` |
| `airflow-scheduler` | Agendamento e disparo de tarefas | Interna (`8974`) |
| `airflow-worker` | Execução distribuída das tasks via Celery | Interna |
| `airflow-triggerer` | Suporte a operadores assíncronos / deferrable | Interna |
| `flower` *(profile `flower`)* | Monitoramento dos workers Celery | `5555` → `5555` |
| `airflow-cli` *(profile `debug`)* | CLI interativa do Airflow | — |

> **Dependência adicional configurada:** `apache-airflow-providers-databricks==6.0.0` via `_PIP_ADDITIONAL_REQUIREMENTS`.

---

## 📁 Estrutura do Repositório

```text
Pepiline_TMDB/
├── analystics/                         # Notebooks de exploração e validação da API TMDB
│   ├── authentification-api-tmdb.ipynb # Teste de autenticação via Bearer Token (.env)
│   └── get-api-tmdb.ipynb              # Exploração de endpoints (/discover/movie e /genre/movie/list) e Pandas
├── assets/                             # Imagens e recursos visuais da documentação
│   └── pipeline_execution.jpg          # Visualização da execução da DAG
├── config/                             # Configurações locais (ignorado no Git via .gitignore)
│   └── desenvolvimento.env             # Token local usado nos notebooks exploratórios
├── dags/
│   └── tmdb-databricks.py              # DAG principal (dag_tmdb_databricks)
├── data/                               # Diretório auxiliar para dados locais
├── deploy/                             # Estrutura espelho para deploy (config, dags, logs, plugins)
├── logs/                               # Logs de execução gerados pelos containers do Airflow
├── plugins/                            # Plugins customizados do Airflow
├── PySpark-Analystics/                 # Sub-repositório reservado para análises futuras com PySpark no Databricks
├── .gitignore
├── docker-compose.yaml                 # Stack completa do Airflow 2.7.1 (CeleryExecutor)
├── LICENSE                             # Licença MIT
└── README.md
```

---

## ⚙️ Configuração e Como Executar

### 1. Pré-requisitos
- **Docker** e **Docker Compose** instalados (mínimo recomendado: 4 GB RAM, 2 CPUs e 10 GB em disco).
- Conta no **TMDB** com **API Key (v3)** ativa.
- Workspace no **Databricks Cloud** com **Unity Catalog** habilitado, Volume criado em `/Volumes/tmdb/default/tmdb/` e um **Personal Access Token (PAT)**.

### 2. Clonar o repositório
```bash
git clone https://github.com/YuriSG0/Pepiline_TMDB.git
cd Pepiline_TMDB
```

### 3. Configurar ambiente local (opcional para notebooks)
Crie ou edite o arquivo `config/desenvolvimento.env` (já ignorado pelo `.gitignore`) caso deseje executar os notebooks em `analystics/`:
```env
token='Bearer <SEU_TOKEN_LEITURA_TMDB>'
```

### 4. Subir o Apache Airflow via Docker Compose
Inicialize o banco de dados e crie o usuário padrão (`airflow` / `airflow`):
```bash
docker compose up airflow-init
```

Em seguida, suba os serviços em segundo plano:
```bash
docker compose up -d
```

Acesse a interface web do Airflow em:
👉 **http://localhost:8082** *(Usuário: `airflow` | Senha: `airflow`)*

*(Opcional)* Para subir também o painel Celery Flower (`http://localhost:5555`):
```bash
docker compose --profile flower up -d
```

### 5. Configurar Connections e Variables no Airflow

Na interface web do Airflow, configure os itens abaixo antes de executar a DAG:

#### **Connections** (`Admin` → `Connections`)
| Conn ID | Conn Type | Host |
| :--- | :--- | :--- |
| `url-authentication-TMDB` | `HTTP` | `https://api.themoviedb.org/3/movie/11` |
| `url-genero` | `HTTP` | `https://api.themoviedb.org/3/genre/movie/list` |
| `url-movie-TMDB` | `HTTP` | `https://api.themoviedb.org/3/discover/movie` |
| `databricks` | `HTTP` / `Databricks` | `https://<sua-instancia>.cloud.databricks.com` |

#### **Variables** (`Admin` → `Variables`)
| Key | Val (Descrição) |
| :--- | :--- |
| `api-key-TMDB` | Sua API Key v3 do TMDB (`<SUA_API_KEY_TMDB>`) |
| `token-databricks` | Seu Personal Access Token do Databricks (`<SEU_TOKEN_DATABRICKS>`) |

### 6. Executar a DAG
A DAG `dag_tmdb_databricks` está configurada com `schedule=None` (disparo manual) e `catchup=False`:
1. Na UI do Airflow (`http://localhost:8082`), ative o toggle da DAG **`dag_tmdb_databricks`**.
2. Clique em **Trigger DAG** (ícone ▶️).
3. Acompanhe os logs e o grafo de execução pelos TaskGroups até o status **`SUCCESS`**.

---

## 🧪 Notebooks de Exploração (`analystics/`)

Antes de consolidar a DAG no Airflow, os endpoints e transformações foram prototipados em Jupyter Notebooks:
- [`analystics/authentification-api-tmdb.ipynb`](analystics/authentification-api-tmdb.ipynb): validação de autenticação HTTP (`200 OK`) na API do TMDB com `python-dotenv`.
- [`analystics/get-api-tmdb.ipynb`](analystics/get-api-tmdb.ipynb): análise do retorno de `/3/genre/movie/list` e `/3/discover/movie`, inspeção de schema em `pandas.DataFrame`, teste de `explode('genre_ids')` e definição das colunas a descartar.

---

## 🚀 Próximos Passos e Melhorias Planejadas

- **Camada Analítica (`PySpark-Analystics/`)**: consumir `film.json` e `genres.json` no Databricks a partir do Volume `/Volumes/tmdb/default/tmdb/` usando PySpark (arquitetura Medalhão Bronze → Silver → Gold).
- **Paginação na extração TMDB**: iterar por múltiplas páginas (`page=1..N`) em `request_film` para ampliar o volume ingerido além dos 20 registros iniciais.
- **Agendamento e parametrização**: definir `schedule` (ex.: `@daily`) e ajustar a URL em `subir_volume_film` para remover a barra dupla (`files//Volumes/...` → `files/Volumes/...`).
- **Imagem Docker customizada**: substituir `_PIP_ADDITIONAL_REQUIREMENTS` por um `Dockerfile` próprio em ambientes de produção, conforme recomendado pelo Airflow.

---

## 📄 Licença

Este projeto está sob a licença **MIT**. Consulte o arquivo [LICENSE](LICENSE) para mais detalhes.
