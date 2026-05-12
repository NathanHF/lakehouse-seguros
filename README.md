# 🏛️ Lakehouse Seguros — Arquitetura Medalhão no Databricks

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://databricks.com)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366?style=for-the-badge&logo=delta&logoColor=white)](https://delta.io)
[![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://python.org)

> **Trabalho 3 — Engenharia de Dados**  
> Implementação de pipeline de dados completo com arquitetura Medalhão (Landing → Bronze → Silver → Gold) no Databricks, com orquestração via Jobs & Pipelines.

---

## 📋 Sumário

- [Visão Geral](#visão-geral)
- [Arquitetura](#arquitetura)
- [Modelo de Dados](#modelo-de-dados)
- [Estrutura do Repositório](#estrutura-do-repositório)
- [Notebooks](#notebooks)
- [Como Executar](#como-executar)
- [Configuração do Job](#configuração-do-job)
- [Data Quality](#data-quality)
- [Modelo Dimensional](#modelo-dimensional-gold)

---

## 🎯 Visão Geral

Este projeto implementa um **pipeline de dados completo** para uma seguradora de automóveis, seguindo a **Arquitetura Medalhão** no Databricks (experiência PaaS):

| Camada      | Formato   | Descrição                                         |
|-------------|-----------|---------------------------------------------------|
| **Landing** | CSV       | Arquivos brutos extraídos do banco relacional     |
| **Bronze**  | Delta Lake| Ingestão direta sem transformações                |
| **Silver**  | Delta Lake| Dados com qualidade e tipagem aplicadas           |
| **Gold**    | Delta Lake| Modelagem dimensional (Ralph Kimball)             |

### Domínio: Seguradora de Automóveis

O banco de dados representa o domínio de uma seguradora com as seguintes entidades:

- **Clientes** com endereços e telefones
- **Carros** com marca, modelo, cor e ano
- **Apólices** vinculando clientes a veículos
- **Sinistros** ocorridos com os veículos segurados
- **Localidades** (municípios, estados e regiões do Brasil)

---

## 🏗️ Arquitetura

```
┌──────────────────────────────────────────────────────────────────────┐
│                        DATABRICKS WORKSPACE                          │
│                                                                      │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────────┐  │
│  │ LANDING  │───▶│  BRONZE  │───▶│  SILVER  │───▶│    GOLD      │  │
│  │          │    │          │    │          │    │              │  │
│  │ CSV files│    │Delta Lake│    │Delta Lake│    │Delta Lake    │  │
│  │(Volume)  │    │(raw)     │    │(quality) │    │(dimensional) │  │
│  └──────────┘    └──────────┘    └──────────┘    └──────────────┘  │
│       │               │               │                │            │
│    001_prep        002_bronze      003_silver       004_gold        │
│                                                                      │
│  ┌───────────────────────────────────────────────────────────────┐  │
│  │              JOB ORQUESTRADOR (sequencial)                    │  │
│  │   001 ──▶ 002 ──▶ 003 ──▶ 004                                │  │
│  └───────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 🗄️ Modelo de Dados

### Tabelas da fonte (Landing/Bronze/Silver)

```
regiao ◀── estado ◀── municipio ◀── endereco ──▶ cliente ──▶ telefone
                                                     │
                                                  apolice ──▶ carro ──▶ modelo ──▶ marca
                                                     │
                                                  sinistro
```

### Modelo Dimensional (Gold)

```
                       ┌────────────────┐
                       │  FATO_SINISTRO │
                       │────────────────│
    ┌──────────────────│ SK_CARRO       │──────────────────┐
    │      ┌───────────│ SK_CLIENTE     │───────────┐      │
    │      │    ┌──────│ SK_APOLICE     │──────┐    │      │
    │      │    │      │ SK_LOCALIDADE  │      │    │      │
    │      │    │      │ SK_DATA        │      │    │      │
    │      │    │      │ VL_COBERTURA   │      │    │      │
    │      │    │      │ VL_FRANQUIA    │      │    │      │
    │      │    │      └────────────────┘      │    │      │
    ▼      ▼    ▼                              ▼    ▼      ▼
DIM_CARRO │ DIM_APOLICE              DIM_LOCALIDADE DIM_CLIENTE
          ▼
       DIM_DATA
```

---

## 📁 Estrutura do Repositório

```
lakehouse-seguros/
│
├── notebooks/
│   ├── 001_preparando_ambiente.py   # Cria schemas e volumes
│   ├── 002_bronze.py                # CSV Landing → Delta Bronze
│   ├── 003_silver.py                # Bronze → Silver (Data Quality)
│   ├── 004_gold.py                  # Silver → Gold (Dimensional)
│   └── 005_destruindo_ambiente.py   # Drop de todos os schemas
│
├── data/                            # Arquivos CSV de exemplo
│   ├── apolice.csv
│   ├── carro.csv
│   ├── cliente.csv
│   ├── endereco.csv
│   ├── estado.csv
│   ├── marca.csv
│   ├── modelo.csv
│   ├── municipio.csv
│   ├── regiao.csv
│   ├── sinistro.csv
│   └── telefone.csv
│
├── docs/
│   ├── index.md                     # Documentação principal (MkDocs)
│   ├── arquitetura.md
│   ├── notebooks.md
│   └── modelo_dimensional.md
│
├── mkdocs.yml                       # Configuração MkDocs
└── README.md                        # Este arquivo
```

---

## 📓 Notebooks

| # | Notebook                      | Descrição                                              |
|---|-------------------------------|--------------------------------------------------------|
| 1 | `001_preparando_ambiente.py`  | Cria schemas (`landing`, `bronze`, `silver`, `gold`) e o volume `landing.dados` |
| 2 | `002_bronze.py`               | Lê 11 CSVs do volume e grava em Delta Lake no schema bronze |
| 3 | `003_silver.py`               | Aplica Data Quality em todas as tabelas e grava no silver |
| 4 | `004_gold.py`                 | Constrói modelo estrela com 5 dimensões + 1 fato      |
| 5 | `005_destruindo_ambiente.py`  | Remove todos os schemas (uso em dev/testes)           |

---

## 🚀 Como Executar

### Pré-requisitos

- Conta no [Databricks Free Edition](https://www.databricks.com/try-databricks)
- Cluster serverless ou cluster com DBR 14.x+
- Unity Catalog habilitado

### Passo a passo

#### 1. Clonar o repositório

```bash
git clone https://github.com/seu-usuario/lakehouse-seguros.git
```

#### 2. Fazer upload dos CSVs para o Volume Landing

No Databricks, após executar o notebook 001 (que cria o volume), faça upload:

```
Catalog Explorer → workspace → landing → dados → Upload files
```

Suba todos os arquivos da pasta `data/`.

#### 3. Importar os notebooks

No Databricks Workspace:
```
Workspace → Import → Upload → selecione os .py da pasta notebooks/
```

#### 4. Executar manualmente (desenvolvimento)

Execute na ordem:
```
001 → 002 → 003 → 004
```

#### 5. Configurar o Job (produção)

Veja a seção [Configuração do Job](#configuração-do-job) abaixo.

---

## ⚙️ Configuração do Job

### Criando o Job no Databricks

1. Acesse **Workflows → Jobs → Create Job**
2. Nomeie: `job_lakehouse_seguros`
3. Adicione as tasks na ordem:

| Task              | Notebook                     | Depends on        |
|-------------------|------------------------------|-------------------|
| `preparar_env`    | `001_preparando_ambiente.py` | —                 |
| `ingestao_bronze` | `002_bronze.py`              | `preparar_env`    |
| `qualidade_silver`| `003_silver.py`              | `ingestao_bronze` |
| `modelo_gold`     | `004_gold.py`                | `qualidade_silver`|

4. Configure o cluster: **Serverless** (recomendado para Free Edition)
5. Opcional: agende com **CRON** (ex.: diariamente às 6h)

### Exemplo de configuração via JSON

```json
{
  "name": "job_lakehouse_seguros",
  "tasks": [
    {
      "task_key": "preparar_env",
      "notebook_task": { "notebook_path": "/Workspace/notebooks/001_preparando_ambiente" }
    },
    {
      "task_key": "ingestao_bronze",
      "depends_on": [{ "task_key": "preparar_env" }],
      "notebook_task": { "notebook_path": "/Workspace/notebooks/002_bronze" }
    },
    {
      "task_key": "qualidade_silver",
      "depends_on": [{ "task_key": "ingestao_bronze" }],
      "notebook_task": { "notebook_path": "/Workspace/notebooks/003_silver" }
    },
    {
      "task_key": "modelo_gold",
      "depends_on": [{ "task_key": "qualidade_silver" }],
      "notebook_task": { "notebook_path": "/Workspace/notebooks/004_gold" }
    }
  ]
}
```

---

## ✅ Data Quality (Silver)

As seguintes regras são aplicadas na camada Silver:

| Tabela      | Regra aplicada                                                   |
|-------------|------------------------------------------------------------------|
| Todas        | `dropDuplicates()` — remove linhas duplicadas                   |
| Todas        | Drop de registros com chave primária nula                        |
| Strings      | `trim()` + `upper()` — padronização de texto                    |
| Datas        | Cast explícito para `DateType`                                   |
| `cliente`   | CPF válido: exatamente 11 dígitos                                |
| `apolice`   | `dt_fim_vigencia > dt_inicio_vigencia`                           |
| `apolice`   | `vl_cobertura > 0` e `vl_franquia >= 0`                         |
| `carro`     | Ano entre 1950 e 2025                                            |

---

## 📊 Modelo Dimensional (Gold)

### Dimensões

| Dimensão         | Chave Natural  | Descrição                          |
|------------------|----------------|------------------------------------|
| `dim_carro`      | PLACA          | Carro com marca, modelo, cor, ano  |
| `dim_cliente`    | CD_CLIENTE     | Dados cadastrais do cliente        |
| `dim_apolice`    | CD_APOLICE     | Vigência e valores da apólice      |
| `dim_localidade` | CD_MUNICIPIO   | Município, estado e região         |
| `dim_data`       | SK_DATA (int)  | Calendário analítico               |

### Fato

| Fato             | Métricas                           |
|------------------|------------------------------------|
| `fato_sinistro`  | `VL_COBERTURA`, `VL_FRANQUIA`      |

---

## 👥 Contribuidores

- Desenvolvido como trabalho acadêmico de Engenharia de Dados

---

## 📄 Licença

Este projeto é de uso acadêmico.
