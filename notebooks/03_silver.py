# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver
# MAGIC Tipagem tolerante, validação (inválidos vão para a quarentena com o motivo), alinhamento à janela de
# MAGIC 15 minutos e deduplicação por hash SHA-256 de (CMTS, janela), mantendo a leitura mais recente.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from hfc_lakehouse import pipeline

pipeline.etapa_silver(spark)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT motivo, count(*) AS linhas FROM workspace.hfc.silver_hfc_quarentena GROUP BY motivo
