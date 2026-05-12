# Databricks notebook source
# MAGIC %md
# MAGIC # 002 - Camada Bronze
# MAGIC ## Leitura dos CSVs do Volume Landing → Gravação em Delta Lake
# MAGIC
# MAGIC Este notebook lê todos os arquivos CSV do volume `workspace.landing.dados`
# MAGIC e grava cada tabela no schema **Bronze** em formato **Delta Lake**.
# MAGIC
# MAGIC ### Tabelas processadas:
# MAGIC - `apolice`, `carro`, `cliente`, `endereco`, `estado`
# MAGIC - `marca`, `modelo`, `municipio`, `regiao`, `sinistro`, `telefone`

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configurações

# COMMAND ----------

VOLUME_PATH = "/Volumes/workspace/landing/dados"
BRONZE_SCHEMA = "workspace.bronze"

print(f"Volume Landing : {VOLUME_PATH}")
print(f"Schema Bronze  : {BRONZE_SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Listando arquivos disponíveis no Volume Landing

# COMMAND ----------

files = dbutils.fs.ls(VOLUME_PATH)
for f in files:
    print(f.name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Função auxiliar: leitura CSV → Delta Bronze

# COMMAND ----------

def csv_to_bronze(table_name: str, header: bool = True, sep: str = ",") -> None:
    """
    Lê um arquivo CSV do volume Landing e grava como tabela Delta no schema Bronze.
    
    Args:
        table_name : Nome da tabela (sem extensão)
        header     : Se o CSV possui cabeçalho
        sep        : Separador de colunas
    """
    path = f"{VOLUME_PATH}/{table_name}.csv"
    target = f"{BRONZE_SCHEMA}.{table_name}"

    print(f"[INFO] Lendo: {path}")

    df = (
        spark.read
             .format("csv")
             .option("header", header)
             .option("sep", sep)
             .option("inferSchema", "true")
             .option("encoding", "UTF-8")
             .load(path)
    )

    row_count = df.count()
    print(f"[INFO] Registros lidos : {row_count}")

    (
        df.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(target)
    )

    print(f"[OK]   Tabela gravada  : {target}")
    print("-" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingestão: CSV → Bronze (todas as tabelas)

# COMMAND ----------

tabelas = [
    "apolice",
    "carro",
    "cliente",
    "endereco",
    "estado",
    "marca",
    "modelo",
    "municipio",
    "regiao",
    "sinistro",
    "telefone",
]

for tabela in tabelas:
    csv_to_bronze(tabela)

print("\n✅ Todas as tabelas gravadas na camada Bronze com sucesso!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificação das tabelas criadas

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Detalhes das tabelas Delta

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL bronze.apolice;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze.apolice LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze.cliente LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze.sinistro LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Camada Bronze concluída!
# MAGIC
# MAGIC Próximo passo: executar o notebook **003 - Silver** para aplicar Data Quality.
