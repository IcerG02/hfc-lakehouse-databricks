# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Reset
# MAGIC Apaga todas as tabelas, arquivos e checkpoints do projeto. Use para recomeçar do zero.

# COMMAND ----------

spark.sql("DROP SCHEMA IF EXISTS workspace.hfc CASCADE")
