# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Análises (consumo da Gold)
# MAGIC Perguntas de negócio respondidas direto da camada Gold.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- CMTS com pior taxa offline no mês (candidatos a manutenção)
# MAGIC SELECT cmts_id, cluster_id, online_medio + offline_medio AS modems, round(taxa_offline * 100, 2) AS pct_offline
# MAGIC FROM workspace.hfc.gold_hfc_mes
# MAGIC WHERE mes = '2026-10'
# MAGIC ORDER BY taxa_offline DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Perfil horário de modems offline (em que horas a rede sofre mais)
# MAGIC SELECT hour(hora) AS hora_do_dia, round(avg(taxa_offline) * 100, 3) AS pct_offline_medio
# MAGIC FROM workspace.hfc.gold_hfc_hora
# MAGIC GROUP BY 1 ORDER BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Histórico das checagens de qualidade
# MAGIC SELECT * FROM workspace.hfc.qualidade_execucoes ORDER BY executado_em DESC, checagem
