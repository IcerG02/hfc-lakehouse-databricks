"""Etapas do pipeline, chamadas pelos notebooks (Databricks) e pelo run_local.py."""
from datetime import datetime

from pyspark.sql import functions as F

from . import bronze, gold, qualidade, silver
from .config import gravar_tabela, ler_tabela

TABELAS_GOLD = {
    "gold_hfc_hora": None, "gold_hfc_dia": None, "gold_hfc_semana": None,
    "gold_hfc_mes": None, "gold_disponibilidade_cluster_dia": None,
}


def etapa_bronze(spark, base_local="dados"):
    bronze.ingerir(spark, base_local)


def etapa_silver(spark, base_local="dados"):
    b = ler_tabela(spark, bronze.TABELA, base_local)
    s, q = silver.transformar(b)
    gravar_tabela(s, silver.TABELA, "overwrite", base_local)
    gravar_tabela(q, silver.TABELA_QUARENTENA, "overwrite", base_local)


def etapa_gold(spark, base_local="dados"):
    s = ler_tabela(spark, silver.TABELA, base_local)
    hora = gold.por_hora(s)
    gravar_tabela(hora, "gold_hfc_hora", "overwrite", base_local)
    hora = ler_tabela(spark, "gold_hfc_hora", base_local)
    dia = gold.por_dia(hora)
    gravar_tabela(dia, "gold_hfc_dia", "overwrite", base_local)
    dia = ler_tabela(spark, "gold_hfc_dia", base_local)
    gravar_tabela(gold.por_semana(dia), "gold_hfc_semana", "overwrite", base_local)
    gravar_tabela(gold.por_mes(dia), "gold_hfc_mes", "overwrite", base_local)
    gravar_tabela(gold.disponibilidade_cluster_dia(dia), "gold_disponibilidade_cluster_dia",
                  "overwrite", base_local)


def etapa_qualidade(spark, base_local="dados", falhar=True):
    t = lambda n: ler_tabela(spark, n, base_local)
    res = qualidade.checar(t(bronze.TABELA), t(silver.TABELA), t(silver.TABELA_QUARENTENA),
                           t("gold_hfc_hora"), t("gold_hfc_semana"))
    agora = datetime.now()
    df = spark.createDataFrame([(agora, n, ok, d) for n, ok, d in res],
                               "executado_em timestamp, checagem string, ok boolean, detalhe string")
    gravar_tabela(df, "qualidade_execucoes", "append", base_local)
    falhas = [n for n, ok, _ in res if not ok]
    if falhar and falhas:
        raise AssertionError(f"Checagens com falha: {falhas}")
    return res
