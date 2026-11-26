# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Qualidade
# MAGIC Reconciliação entre camadas e regras de negócio. O resultado vai para `qualidade_execucoes`
# MAGIC (histórico). Se alguma checagem falhar, o notebook gera erro e o Job fica vermelho.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from hfc_lakehouse import pipeline

resultado = pipeline.etapa_qualidade(spark, falhar=False)
display(spark.createDataFrame(resultado, "checagem string, ok boolean, detalhe string"))

# COMMAND ----------

falhas = [n for n, ok, _ in resultado if not ok]
assert not falhas, f"Checagens com falha: {falhas}"
