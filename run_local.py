"""Roda o pipeline inteiro localmente, com PySpark puro (sem Databricks).

Uso:
    pip install -r requirements-dev.txt
    python run_local.py

As tabelas são gravadas em Parquet dentro de dados/lakehouse/.
"""
import os
import shutil
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))

from pyspark.sql import SparkSession  # noqa: E402

from hfc_lakehouse import gerador, pipeline  # noqa: E402
from hfc_lakehouse.config import caminhos, ler_tabela  # noqa: E402

BASE = "dados"


def main():
    shutil.rmtree(BASE, ignore_errors=True)
    resumo = gerador.gerar(caminhos(BASE).landing, "conf/perfil_sintetico.json")
    print("Gerado:", resumo)

    spark = (SparkSession.builder.master("local[*]").appName("hfc_lakehouse")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    for nome, etapa in [("bronze", pipeline.etapa_bronze), ("silver", pipeline.etapa_silver),
                        ("gold", pipeline.etapa_gold)]:
        etapa(spark, BASE)
        print(f"[ok] {nome}")

    print("\nChecagens de qualidade:")
    for nome, ok, detalhe in pipeline.etapa_qualidade(spark, BASE, falhar=False):
        print(f"  {'OK   ' if ok else 'FALHA'} {nome}: {detalhe}")

    print("\nQuarentena por motivo:")
    ler_tabela(spark, "silver_hfc_quarentena", BASE).groupBy("motivo").count().show()
    print("Disponibilidade por cluster (primeiros dias):")
    ler_tabela(spark, "gold_disponibilidade_cluster_dia", BASE).orderBy("data", "cluster_id").show(8)
    spark.stop()


if __name__ == "__main__":
    main()
