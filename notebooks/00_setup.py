# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Cria o schema `workspace.hfc` e o Volume onde os CSVs vão chegar.
# MAGIC Rode uma vez, antes dos outros notebooks.

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.hfc")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.hfc.arquivos")
display(spark.sql("SHOW VOLUMES IN workspace.hfc"))
