"""Camada Bronze: os CSVs exatamente como chegaram, mais metadados de ingestão.

Tudo é lido como texto: assim nenhuma linha malformada se perde na leitura.
A validação e a conversão de tipos ficam para a Silver.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .config import NO_DATABRICKS, caminhos, gravar_tabela, nome_tabela

COLUNAS = ["ts", "cluster_id", "cidade_id", "cmts_id", "online", "offline"]
SCHEMA_BRUTO = StructType([StructField(c, StringType()) for c in COLUNAS])

TABELA = "bronze_hfc_status"


def _com_metadados(df):
    return (df.withColumn("_arquivo", F.col("_metadata.file_name"))
              .withColumn("_ingestao", F.current_timestamp()))


def ingerir(spark, base_local="dados"):
    """Databricks: Auto Loader incremental (só lê arquivos novos).
    Local: leitura em lote de toda a pasta de chegada."""
    c = caminhos(base_local)
    if NO_DATABRICKS:
        fluxo = (spark.readStream.format("cloudFiles")
                 .option("cloudFiles.format", "csv")
                 .option("header", "true")
                 .schema(SCHEMA_BRUTO)
                 .load(c.landing))
        consulta = (_com_metadados(fluxo).writeStream
                    .option("checkpointLocation", f"{c.checkpoints}/{TABELA}")
                    .trigger(availableNow=True)
                    .toTable(nome_tabela(TABELA)))
        consulta.awaitTermination()
    else:
        df = spark.read.option("header", "true").schema(SCHEMA_BRUTO).csv(c.landing)
        gravar_tabela(_com_metadados(df), TABELA, "overwrite", base_local)
