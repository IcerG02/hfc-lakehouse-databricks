# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Gerar dados sintéticos
# MAGIC Simula a chegada de um mês de coletas de status de modems HFC (um CSV por dia) no Volume `landing`.
# MAGIC Os parâmetros estatísticos ficam em `conf/perfil_sintetico.json`. O gerador injeta de propósito
# MAGIC duplicadas, atrasos, um reenvio corrigido e registros inválidos, para testar o pipeline.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from hfc_lakehouse import gerador
from hfc_lakehouse.config import caminhos

resumo = gerador.gerar(caminhos().landing, os.path.abspath("../conf/perfil_sintetico.json"), mes="2026-10")
resumo

# COMMAND ----------

display(dbutils.fs.ls(caminhos().landing))
