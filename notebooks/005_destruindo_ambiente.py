# Databricks notebook source
# MAGIC %md
# MAGIC # 005 - Destruindo o Ambiente
# MAGIC ## ⚠️ ATENÇÃO: Este notebook apaga TODOS os schemas e dados!
# MAGIC
# MAGIC Use apenas para resetar o ambiente de desenvolvimento/testes.
# MAGIC **NÃO execute em produção.**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- Remove todas as camadas em ordem (respeita dependências)
# MAGIC -- ============================================================
# MAGIC DROP SCHEMA IF EXISTS workspace.gold    CASCADE;
# MAGIC DROP SCHEMA IF EXISTS workspace.silver  CASCADE;
# MAGIC DROP SCHEMA IF EXISTS workspace.bronze  CASCADE;
# MAGIC DROP SCHEMA IF EXISTS workspace.landing CASCADE;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificação

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN workspace;

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Ambiente destruído. Execute o notebook 001 para recriar.
