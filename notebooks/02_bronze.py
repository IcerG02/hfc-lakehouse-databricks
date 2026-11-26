# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze
# MAGIC Ingestão incremental com **Auto Loader**: cada execução lê só os arquivos novos do Volume e grava em
# MAGIC `workspace.hfc.bronze_hfc_status` (Delta), com o nome do arquivo e o horário de ingestão.
# MAGIC Tudo entra como texto: nenhuma linha malformada se perde aqui.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from hfc_lakehouse import pipeline

pipeline.etapa_bronze(spark)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _arquivo, count(*) AS linhas, max(_ingestao) AS ingestao
# MAGIC FROM workspace.hfc.bronze_hfc_status
# MAGIC GROUP BY _arquivo ORDER BY _arquivo DESC
