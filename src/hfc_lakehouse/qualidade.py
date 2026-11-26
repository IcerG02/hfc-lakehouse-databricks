"""Checagens de qualidade entre as camadas.

Cada checagem devolve (nome, ok, detalhe). O notebook de qualidade grava o
resultado numa tabela de histórico e falha o job se alguma checagem falhar,
para o problema aparecer no monitoramento em vez de passar despercebido.
"""
from pyspark.sql import functions as F


def checar(bronze, silver, quarentena, hora, semana):
    res = []

    def add(nome, ok, detalhe):
        res.append((nome, bool(ok), str(detalhe)))

    n_bronze = bronze.count()
    n_silver = silver.count()
    n_quar = quarentena.count()
    n_validos = n_bronze - n_quar
    n_dup = n_validos - n_silver
    add("reconciliacao_bronze_silver", n_dup >= 0,
        f"bronze={n_bronze} silver={n_silver} quarentena={n_quar} duplicadas_removidas={n_dup}")

    n_chaves = silver.select("chave").distinct().count()
    add("silver_chave_unica", n_chaves == n_silver, f"chaves={n_chaves} linhas={n_silver}")

    nulos = silver.where(F.col("cmts_id").isNull() | F.col("janela_15min").isNull()).count()
    add("silver_sem_nulos_criticos", nulos == 0, f"linhas_com_nulo={nulos}")

    pct_quar = n_quar / n_bronze if n_bronze else 0
    add("quarentena_abaixo_de_1pct", pct_quar < 0.01, f"{pct_quar:.4%} das linhas")

    max_coletas = hora.agg(F.max("coletas")).first()[0] or 0
    add("gold_hora_ate_4_coletas", max_coletas <= 4, f"max_coletas={max_coletas}")

    fora = hora.where((F.col("taxa_offline") < 0) | (F.col("taxa_offline") > 1)).count()
    add("gold_taxa_offline_entre_0_e_1", fora == 0, f"linhas_fora={fora}")

    semanas_2_meses = (semana.groupBy("semana_inicio")
                       .agg(F.countDistinct("mes_referencia").alias("m"))
                       .where("m > 1").count())
    add("gold_semana_em_um_unico_mes", semanas_2_meses == 0, f"semanas_duplicadas={semanas_2_meses}")
    return res
