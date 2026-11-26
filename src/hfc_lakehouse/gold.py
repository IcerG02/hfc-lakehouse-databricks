"""Camada Gold: agregações prontas para consumo (painéis, relatórios, PCP da rede).

Decisões de negócio:
- Linhas zeradas são falha de coleta: ficam fora das médias e são contadas à parte.
- Dia, semana e mês usam a MÉDIA das horas (AVG), não a soma: um CMTS com menos
  de 24 horas de dados num dia não fica subestimado.
- Semana ISO começa na segunda-feira. Uma semana pertence ao mês em que cai a sua
  segunda-feira (``mes_referencia``), então nenhuma semana é contada em dois meses.
"""
from pyspark.sql import functions as F

CHAVE_CMTS = ["cmts_id", "cluster_id", "cidade_id"]


def _medias(prefixo_online, prefixo_offline):
    return [
        F.round(F.avg(prefixo_online)).cast("long").alias("online_medio"),
        F.round(F.avg(prefixo_offline)).cast("long").alias("offline_medio"),
    ]


def por_hora(silver):
    validas = F.col("linha_zerada") == F.lit(False)
    return (silver
            .withColumn("hora", F.date_trunc("hour", "janela_15min"))
            .groupBy("hora", *CHAVE_CMTS)
            .agg(F.count("*").alias("coletas"),
                 F.sum(F.col("linha_zerada").cast("int")).alias("linhas_zeradas"),
                 F.round(F.avg(F.when(validas, F.col("online")))).cast("long").alias("online_medio"),
                 F.round(F.avg(F.when(validas, F.col("offline")))).cast("long").alias("offline_medio"))
            .withColumn("taxa_offline",
                        F.expr("try_divide(offline_medio, online_medio + offline_medio)"))
            .withColumn("data", F.to_date("hora")))


def por_dia(hora):
    return (hora.where(F.col("online_medio").isNotNull())
            .groupBy("data", *CHAVE_CMTS)
            .agg(F.count("*").alias("horas_com_dados"),
                 *_medias("online_medio", "offline_medio"),
                 F.max("taxa_offline").alias("pior_taxa_offline_hora"))
            .withColumn("taxa_offline",
                        F.expr("try_divide(offline_medio, online_medio + offline_medio)")))


def por_semana(dia):
    return (dia
            .withColumn("semana_inicio", F.to_date(F.date_trunc("week", "data")))
            .withColumn("mes_referencia", F.date_format("semana_inicio", "yyyy-MM"))
            .groupBy("semana_inicio", "mes_referencia", *CHAVE_CMTS)
            .agg(F.count("*").alias("dias_com_dados"),
                 *_medias("online_medio", "offline_medio"))
            .withColumn("taxa_offline",
                        F.expr("try_divide(offline_medio, online_medio + offline_medio)")))


def por_mes(dia):
    return (dia
            .withColumn("mes", F.date_format("data", "yyyy-MM"))
            .groupBy("mes", *CHAVE_CMTS)
            .agg(F.count("*").alias("dias_com_dados"),
                 *_medias("online_medio", "offline_medio"))
            .withColumn("taxa_offline",
                        F.expr("try_divide(offline_medio, online_medio + offline_medio)")))


def disponibilidade_cluster_dia(dia):
    """Visão de negócio: % de modems online por cluster e dia, ponderada pelo
    tamanho de cada CMTS (um CMTS grande pesa mais que um pequeno)."""
    return (dia.groupBy("data", "cluster_id")
            .agg(F.countDistinct("cmts_id").alias("cmts"),
                 F.sum("online_medio").alias("modems_online"),
                 F.sum("offline_medio").alias("modems_offline"))
            .withColumn("disponibilidade_pct", F.round(
                F.expr("try_divide(modems_online, modems_online + modems_offline)") * 100, 3)))
