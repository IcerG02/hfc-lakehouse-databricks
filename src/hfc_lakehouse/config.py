"""Configuração do projeto: caminhos e forma de gravar tabelas.

O mesmo código roda em dois ambientes:
- Databricks (Free Edition): tabelas Delta no Unity Catalog e arquivos num Volume.
- Local (PySpark puro): tabelas em Parquet dentro da pasta ``dados/``.
"""
import os
from dataclasses import dataclass

NO_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ

CATALOGO = "workspace"  # catálogo padrão do Databricks Free Edition
SCHEMA = "hfc"
VOLUME = "arquivos"


@dataclass(frozen=True)
class Caminhos:
    landing: str      # onde chegam os CSVs brutos
    checkpoints: str  # estado do Auto Loader (só Databricks)
    lakehouse: str    # tabelas locais em Parquet (só local)


def caminhos(base_local: str = "dados") -> Caminhos:
    if NO_DATABRICKS:
        raiz = f"/Volumes/{CATALOGO}/{SCHEMA}/{VOLUME}"
        return Caminhos(f"{raiz}/landing", f"{raiz}/_checkpoints", "")
    base = os.path.abspath(base_local)
    return Caminhos(f"{base}/landing", f"{base}/_checkpoints", f"{base}/lakehouse")


def nome_tabela(tabela: str) -> str:
    return f"{CATALOGO}.{SCHEMA}.{tabela}"


def ler_tabela(spark, tabela: str, base_local: str = "dados"):
    if NO_DATABRICKS:
        return spark.table(nome_tabela(tabela))
    return spark.read.parquet(f"{caminhos(base_local).lakehouse}/{tabela}")


def gravar_tabela(df, tabela: str, modo: str = "overwrite", base_local: str = "dados"):
    """Grava como Delta (Databricks) ou Parquet (local)."""
    if NO_DATABRICKS:
        (df.write.format("delta").mode(modo)
           .option("overwriteSchema", "true")
           .saveAsTable(nome_tabela(tabela)))
    else:
        df.write.mode(modo).parquet(f"{caminhos(base_local).lakehouse}/{tabela}")
