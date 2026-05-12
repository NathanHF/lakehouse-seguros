# 🏛️ Lakehouse Seguros

## Arquitetura Medalhão no Databricks

Bem-vindo à documentação do projeto **Lakehouse Seguros**, um pipeline de dados completo implementado no Databricks usando a **Arquitetura Medalhão**.

---

## 🎯 Objetivo

Construir um pipeline de dados de ponta a ponta para uma **seguradora de automóveis**, extraindo dados de um banco relacional e processando-os em quatro camadas progressivas:

```mermaid
flowchart LR
    A[🗄️ Banco Relacional] -->|CSV| B[📂 LANDING]
    B -->|Delta Lake| C[🥉 BRONZE]
    C -->|Data Quality| D[🥈 SILVER]
    D -->|Kimball| E[🥇 GOLD]
```

---

## 📦 Domínio de Dados

O projeto modela o domínio de uma **seguradora de automóveis** com 11 tabelas:

| Entidade    | Descrição                               |
|-------------|----------------------------------------|
| `cliente`   | Dados cadastrais dos segurados         |
| `telefone`  | Telefones dos clientes                 |
| `endereco`  | Endereços dos clientes                 |
| `carro`     | Veículos segurados                     |
| `marca`     | Marcas dos veículos                    |
| `modelo`    | Modelos dos veículos                   |
| `apolice`   | Contratos de seguro                    |
| `sinistro`  | Ocorrências/acidentes registrados      |
| `municipio` | Municípios do Brasil                   |
| `estado`    | Estados do Brasil                      |
| `regiao`    | Regiões geográficas do Brasil          |

---

## 🚀 Links Rápidos

- [Arquitetura detalhada](arquitetura.md)
- [Descrição dos notebooks](notebooks.md)
- [Modelo dimensional Gold](modelo_dimensional.md)
