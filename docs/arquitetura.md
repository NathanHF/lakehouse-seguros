# 🏗️ Arquitetura

## Visão Geral

O projeto implementa a **Arquitetura Medalhão** (Medallion Architecture) no Databricks, um padrão de design de dados em camadas que progressivamente melhora a qualidade e a estrutura dos dados.

```mermaid
flowchart TB
    subgraph FONTE["🗄️ Fonte de Dados"]
        DB[(Banco Relacional\nPostgreSQL/MySQL)]
    end

    subgraph LANDING["📂 LANDING (Volume)"]
        CSV[Arquivos CSV\napolice.csv\ncarro.csv\ncliente.csv\n...]
    end

    subgraph BRONZE["🥉 BRONZE (Delta Lake)"]
        B1[bronze.apolice]
        B2[bronze.carro]
        B3[bronze.cliente]
        B4[... 11 tabelas]
    end

    subgraph SILVER["🥈 SILVER (Delta Lake)"]
        S1[silver.apolice]
        S2[silver.carro]
        S3[silver.cliente]
        S4[... 11 tabelas]
    end

    subgraph GOLD["🥇 GOLD (Delta Lake)"]
        G1[gold.dim_carro]
        G2[gold.dim_cliente]
        G3[gold.dim_apolice]
        G4[gold.dim_localidade]
        G5[gold.dim_data]
        G6[gold.fato_sinistro]
    end

    DB -->|Extração| CSV
    CSV -->|Notebook 002| BRONZE
    BRONZE -->|Notebook 003\nData Quality| SILVER
    SILVER -->|Notebook 004\nKimball| GOLD
```

---

## Camadas em Detalhe

### 📂 Landing
- **Formato**: CSV
- **Localização**: `workspace.landing.dados` (Unity Catalog Volume)
- **Conteúdo**: Arquivos brutos extraídos do banco de dados relacional
- **Sem transformações**: os dados chegam exatamente como estão na fonte

### 🥉 Bronze
- **Formato**: Delta Lake
- **Schema**: `workspace.bronze`
- **Processo**: Leitura do CSV com `inferSchema=true` + gravação em Delta
- **Sem transformações**: espelho fiel da fonte em formato otimizado
- **Benefício**: histórico imutável, time travel, ACID transactions

### 🥈 Silver
- **Formato**: Delta Lake
- **Schema**: `workspace.silver`
- **Processo**: Aplicação de regras de **Data Quality**
- **Transformações aplicadas**:
    - Remoção de duplicatas
    - Drop de registros com PKs nulas
    - Padronização de strings (`trim` + `upper`)
    - Tipagem explícita (datas, números)
    - Validações de negócio (CPF, datas de vigência, ano do carro)

### 🥇 Gold
- **Formato**: Delta Lake
- **Schema**: `workspace.gold`
- **Processo**: Modelagem dimensional (Ralph Kimball)
- **Modelo**: Star Schema com 5 dimensões + 1 fato

---

## Orquestração com Jobs

Todos os notebooks são executados sequencialmente através de um **Databricks Job**:

```mermaid
flowchart LR
    J1[001\nPreparar Ambiente] --> J2[002\nBronze]
    J2 --> J3[003\nSilver]
    J3 --> J4[004\nGold]

    style J1 fill:#4CAF50,color:#fff
    style J2 fill:#CD7F32,color:#fff
    style J3 fill:#C0C0C0,color:#000
    style J4 fill:#FFD700,color:#000
```

Cada task só inicia após a conclusão bem-sucedida da anterior.
