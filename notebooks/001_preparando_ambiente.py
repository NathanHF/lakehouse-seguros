# Databricks notebook source
# MAGIC %md
# MAGIC # 001 - Preparando o Ambiente
# MAGIC ## Arquitetura Medalhão - Seguradora
# MAGIC
# MAGIC Este notebook cria os **schemas** e **volumes** necessários para a arquitetura Medalhão:
# MAGIC
# MAGIC | Camada   | Descrição                                      |
# MAGIC |----------|------------------------------------------------|
# MAGIC | Landing  | Dados brutos extraídos das fontes (CSV)        |
# MAGIC | Bronze   | Dados em Delta Lake, sem transformações        |
# MAGIC | Silver   | Dados limpos e com qualidade aplicada          |
# MAGIC | Gold     | Modelagem dimensional (Ralph Kimball)          |

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- LANDING: Schema + Volume para armazenar os arquivos CSV
# MAGIC -- ============================================================
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.landing
# MAGIC COMMENT 'Schema para dados brutos (arquivos CSV das fontes)';
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.landing.dados
# MAGIC COMMENT 'Volume para arquivos CSV extraídos do banco de dados relacional';
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- BRONZE: Schema Delta Lake - dados brutos em formato Delta
# MAGIC -- ============================================================
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.bronze
# MAGIC COMMENT 'Schema para dados bronze em Delta Lake (sem transformações)';
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- SILVER: Schema Delta Lake - dados com qualidade aplicada
# MAGIC -- ============================================================
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.silver
# MAGIC COMMENT 'Schema para dados silver em Delta Lake (com Data Quality)';
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- GOLD: Schema Delta Lake - modelagem dimensional
# MAGIC -- ============================================================
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.gold
# MAGIC COMMENT 'Schema para dados gold em Delta Lake (modelagem dimensional - Ralph Kimball)';

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificando schemas criados

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN workspace;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN workspace.landing;

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Ambiente preparado com sucesso!
# MAGIC
# MAGIC Próximo passo: executar o notebook **002 - Bronze** para ingerir os dados do volume Landing.
