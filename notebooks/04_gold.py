# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold
# MAGIC Agregações por hora, dia, semana ISO e mês, e a visão de disponibilidade por cluster.
# MAGIC Linhas zeradas (falha de coleta) ficam fora das médias. Cada semana pertence ao mês da sua segunda-feira.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from hfc_lakehouse import pipeline

pipeline.etapa_gold(spark)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT data, cluster_id, cmts, disponibilidade_pct
# MAGIC FROM workspace.hfc.gold_disponibilidade_cluster_dia
# MAGIC ORDER BY data, cluster_id
