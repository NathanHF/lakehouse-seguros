# Databricks notebook source
# MAGIC %md
# MAGIC # 003 - Camada Silver
# MAGIC ## Data Quality: Bronze → Silver
# MAGIC
# MAGIC Este notebook lê todas as tabelas da camada **Bronze**, aplica regras de
# MAGIC **Data Quality** e grava os dados limpos na camada **Silver** em Delta Lake.
# MAGIC
# MAGIC ### Regras de qualidade aplicadas:
# MAGIC | Regra                        | Descrição                                             |
# MAGIC |------------------------------|-------------------------------------------------------|
# MAGIC | Remoção de duplicatas        | `dropDuplicates()` em todas as tabelas                |
# MAGIC | Remoção de nulos críticos     | Drop de linhas com chave primária nula                |
# MAGIC | Padronização de strings      | `trim()` + `upper()` em colunas de texto              |
# MAGIC | Tipagem de datas             | Cast para `DateType` / `TimestampType`                |
# MAGIC | Padronização numérica        | Cast explícito para `IntegerType` / `DoubleType`      |
# MAGIC | Validação de CPF             | Mantém somente CPFs com 11 dígitos                    |
# MAGIC | Validação de datas futuras   | Remove apólices com data fim < data início            |

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, DoubleType, DateType

SILVER_SCHEMA = "workspace.silver"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leitura das tabelas Bronze

# COMMAND ----------

df_apolice   = spark.read.format("delta").table("bronze.apolice")
df_carro     = spark.read.format("delta").table("bronze.carro")
df_cliente   = spark.read.format("delta").table("bronze.cliente")
df_endereco  = spark.read.format("delta").table("bronze.endereco")
df_estado    = spark.read.format("delta").table("bronze.estado")
df_marca     = spark.read.format("delta").table("bronze.marca")
df_modelo    = spark.read.format("delta").table("bronze.modelo")
df_municipio = spark.read.format("delta").table("bronze.municipio")
df_regiao    = spark.read.format("delta").table("bronze.regiao")
df_sinistro  = spark.read.format("delta").table("bronze.sinistro")
df_telefone  = spark.read.format("delta").table("bronze.telefone")

print("✅ Tabelas Bronze carregadas com sucesso!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Função auxiliar de gravação Silver

# COMMAND ----------

def save_silver(df, table_name: str) -> None:
    """Grava um DataFrame como tabela Delta no schema Silver."""
    target = f"{SILVER_SCHEMA}.{table_name}"
    count = df.count()
    (
        df.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(target)
    )
    print(f"[OK] {target} → {count} registros gravados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Silver: REGIÃO

# COMMAND ----------

silver_regiao = (
    df_regiao
    .dropDuplicates()
    .filter(F.col("cd_regiao").isNotNull())
    .withColumn("cd_regiao",  F.col("cd_regiao").cast(IntegerType()))
    .withColumn("nm_regiao",  F.trim(F.upper(F.col("nm_regiao"))))
)

save_silver(silver_regiao, "regiao")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Silver: ESTADO

# COMMAND ----------

silver_estado = (
    df_estado
    .dropDuplicates()
    .filter(F.col("cd_estado").isNotNull())
    .withColumn("cd_estado",  F.col("cd_estado").cast(IntegerType()))
    .withColumn("cd_regiao",  F.col("cd_regiao").cast(IntegerType()))
    .withColumn("nm_estado",  F.trim(F.upper(F.col("nm_estado"))))
    .withColumn("sigla_uf",   F.trim(F.upper(F.col("sigla_uf"))))
)

save_silver(silver_estado, "estado")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Silver: MUNICÍPIO

# COMMAND ----------

silver_municipio = (
    df_municipio
    .dropDuplicates()
    .filter(F.col("cd_municipio").isNotNull())
    .withColumn("cd_municipio",  F.col("cd_municipio").cast(IntegerType()))
    .withColumn("cd_estado",     F.col("cd_estado").cast(IntegerType()))
    .withColumn("nm_municipio",  F.trim(F.upper(F.col("nm_municipio"))))
)

save_silver(silver_municipio, "municipio")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Silver: MARCA

# COMMAND ----------

silver_marca = (
    df_marca
    .dropDuplicates()
    .filter(F.col("cd_marca").isNotNull())
    .withColumn("cd_marca",  F.col("cd_marca").cast(IntegerType()))
    .withColumn("nm_marca",  F.trim(F.upper(F.col("nm_marca"))))
)

save_silver(silver_marca, "marca")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Silver: MODELO

# COMMAND ----------

silver_modelo = (
    df_modelo
    .dropDuplicates()
    .filter(F.col("cd_modelo").isNotNull())
    .withColumn("cd_modelo",  F.col("cd_modelo").cast(IntegerType()))
    .withColumn("cd_marca",   F.col("cd_marca").cast(IntegerType()))
    .withColumn("nm_modelo",  F.trim(F.upper(F.col("nm_modelo"))))
)

save_silver(silver_modelo, "modelo")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Silver: CLIENTE
# MAGIC ### Regras: CPF com 11 dígitos, sexo padronizado, datas tipadas

# COMMAND ----------

silver_cliente = (
    df_cliente
    .dropDuplicates()
    .filter(F.col("cd_cliente").isNotNull())
    .filter(F.col("cpf").isNotNull())
    # CPF: deve ter exatamente 11 dígitos
    .filter(F.length(F.col("cpf").cast("string")) == 11)
    .withColumn("cd_cliente",    F.col("cd_cliente").cast(IntegerType()))
    .withColumn("nome",          F.trim(F.upper(F.col("nome"))))
    .withColumn("sexo",          F.trim(F.upper(F.col("sexo"))))
    .withColumn("dt_nascimento", F.to_date(F.col("dt_nascimento"), "yyyy-MM-dd"))
)

save_silver(silver_cliente, "cliente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Silver: TELEFONE

# COMMAND ----------

silver_telefone = (
    df_telefone
    .dropDuplicates()
    .filter(F.col("cd_cliente").isNotNull())
    .filter(F.col("nr_telefone").isNotNull())
    .withColumn("cd_cliente",  F.col("cd_cliente").cast(IntegerType()))
    .withColumn("nr_telefone", F.col("nr_telefone").cast(LongType()))
)

save_silver(silver_telefone, "telefone")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Silver: ENDEREÇO

# COMMAND ----------

silver_endereco = (
    df_endereco
    .dropDuplicates()
    .filter(F.col("cd_cliente").isNotNull())
    .withColumn("cd_cliente",   F.col("cd_cliente").cast(IntegerType()))
    .withColumn("cd_municipio", F.col("cd_municipio").cast(IntegerType()))
    .withColumn("ds_endereco",  F.trim(F.upper(F.col("ds_endereco"))))
    .withColumn("nr_endereco",  F.col("nr_endereco").cast(IntegerType()))
    .withColumn("bairro",       F.trim(F.upper(F.col("bairro"))))
)

save_silver(silver_endereco, "endereco")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Silver: CARRO

# COMMAND ----------

silver_carro = (
    df_carro
    .dropDuplicates()
    .filter(F.col("placa").isNotNull())
    .withColumn("placa",      F.trim(F.upper(F.col("placa"))))
    .withColumn("cd_modelo",  F.col("cd_modelo").cast(IntegerType()))
    .withColumn("chassi",     F.col("chassi").cast(LongType()))
    .withColumn("ano",        F.col("ano").cast(IntegerType()))
    .withColumn("cor",        F.trim(F.upper(F.col("cor"))))
    # Ano razoável: entre 1950 e ano atual
    .filter((F.col("ano") >= 1950) & (F.col("ano") <= 2025))
)

save_silver(silver_carro, "carro")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Silver: APÓLICE
# MAGIC ### Regra: dt_fim_vigencia deve ser maior que dt_inicio_vigencia

# COMMAND ----------

silver_apolice = (
    df_apolice
    .dropDuplicates()
    .filter(F.col("cd_apolice").isNotNull())
    .filter(F.col("cd_cliente").isNotNull())
    .withColumn("cd_apolice",          F.col("cd_apolice").cast(IntegerType()))
    .withColumn("cd_cliente",          F.col("cd_cliente").cast(IntegerType()))
    .withColumn("dt_inicio_vigencia",  F.to_date(F.col("dt_inicio_vigencia")))
    .withColumn("dt_fim_vigencia",     F.to_date(F.col("dt_fim_vigencia")))
    .withColumn("vl_cobertura",        F.col("vl_cobertura").cast(DoubleType()))
    .withColumn("vl_franquia",         F.col("vl_franquia").cast(DoubleType()))
    .withColumn("placa",               F.trim(F.upper(F.col("placa"))))
    # Data de fim deve ser posterior à data de início
    .filter(F.col("dt_fim_vigencia") > F.col("dt_inicio_vigencia"))
    # Valores não negativos
    .filter(F.col("vl_cobertura") > 0)
    .filter(F.col("vl_franquia") >= 0)
)

save_silver(silver_apolice, "apolice")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Silver: SINISTRO

# COMMAND ----------

silver_sinistro = (
    df_sinistro
    .dropDuplicates()
    .filter(F.col("cd_sinistro").isNotNull())
    .filter(F.col("placa").isNotNull())
    .withColumn("cd_sinistro",    F.col("cd_sinistro").cast(IntegerType()))
    .withColumn("placa",          F.trim(F.upper(F.col("placa"))))
    .withColumn("dt_sinistro",    F.to_date(F.col("dt_sinistro")))
    .withColumn("local_sinistro", F.col("local_sinistro").cast(IntegerType()))
    .withColumn("condutor",       F.trim(F.upper(F.col("condutor"))))
)

save_silver(silver_sinistro, "sinistro")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificação de todas as tabelas Silver

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.silver;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Contagem de registros por tabela

# COMMAND ----------

tabelas_silver = [
    "regiao", "estado", "municipio", "marca", "modelo",
    "cliente", "telefone", "endereco", "carro", "apolice", "sinistro"
]

print(f"{'Tabela':<15} {'Bronze':>10} {'Silver':>10} {'Diferença':>12}")
print("-" * 50)

for t in tabelas_silver:
    bronze_count = spark.read.format("delta").table(f"bronze.{t}").count()
    silver_count = spark.read.format("delta").table(f"silver.{t}").count()
    diff = bronze_count - silver_count
    print(f"{t:<15} {bronze_count:>10,} {silver_count:>10,} {diff:>12,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Camada Silver concluída!
# MAGIC
# MAGIC Próximo passo: executar o notebook **004 - Gold** para criar o modelo dimensional.
