"""Camada Silver: dados limpos, tipados, validados e sem duplicidade.

Regras:
1. Conversão de tipos tolerante (``try_cast``): valor inválido vira nulo em vez
   de derrubar o job.
2. Registros que falham na validação vão para a tabela de quarentena, com o
   motivo. Nada é descartado em silêncio.
3. O horário é alinhado à janela de 15 minutos da coleta.
4. Deduplicação por chave (CMTS + janela) com hash SHA-256. Quando a mesma
   leitura chega mais de uma vez (duplicada ou reenvio corrigido), fica a mais
   recente.
5. Linhas zeradas (online = offline = 0) são marcadas: indicam falha de coleta,
   não queda de rede.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

TABELA = "silver_hfc_status"
TABELA_QUARENTENA = "silver_hfc_quarentena"
JANELA_SEG = 15 * 60


def tipar(bronze):
    return bronze.select(
        F.col("ts").alias("ts_bruto"),
        F.expr("try_to_timestamp(ts, 'yyyy-MM-dd HH:mm:ss')").alias("ts"),
        F.expr("try_cast(cluster_id AS INT)").alias("cluster_id"),
        F.expr("try_cast(cidade_id AS INT)").alias("cidade_id"),
        F.expr("try_cast(cmts_id AS INT)").alias("cmts_id"),
        F.expr("try_cast(online AS INT)").alias("online"),
        F.expr("try_cast(offline AS INT)").alias("offline"),
        "_arquivo", "_ingestao",
    )


def motivo_invalido():
    """Expressão com o primeiro motivo de invalidade (ou nulo se válido)."""
    return (F.when(F.col("ts").isNull(), "horario_invalido")
             .when(F.col("cmts_id").isNull(), "cmts_ausente")
             .when(F.col("online").isNull() | F.col("offline").isNull(), "contagem_invalida")
             .when((F.col("online") < 0) | (F.col("offline") < 0), "contagem_negativa"))


def separar(tipado):
    """Retorna (válidos, quarentena)."""
    marcado = tipado.withColumn("motivo", motivo_invalido())
    quarentena = marcado.where(F.col("motivo").isNotNull())
    validos = marcado.where(F.col("motivo").isNull()).drop("motivo")
    return validos, quarentena


def padronizar(validos):
    janela = F.timestamp_seconds(F.floor(F.unix_timestamp("ts") / JANELA_SEG) * JANELA_SEG)
    return (validos
            .withColumn("janela_15min", janela)
            .withColumn("data", F.to_date("janela_15min"))
            .withColumn("total", F.col("online") + F.col("offline"))
            .withColumn("linha_zerada", F.col("total") == 0)
            .withColumn("taxa_offline", F.expr("try_divide(offline, total)"))
            .withColumn("chave", F.sha2(F.concat_ws("|", "cmts_id", "janela_15min"), 256)))


def deduplicar(padronizado):
    """Mantém a leitura mais recente de cada chave (ingestão mais nova; em empate,
    o nome de arquivo maior, ex.: ``_reenvio``)."""
    ordem = Window.partitionBy("chave").orderBy(F.col("_ingestao").desc(), F.col("_arquivo").desc())
    return (padronizado.withColumn("_rn", F.row_number().over(ordem))
            .where("_rn = 1").drop("_rn"))


def transformar(bronze):
    """Bronze -> (silver, quarentena)."""
    validos, quarentena = separar(tipar(bronze))
    silver = deduplicar(padronizar(validos)).select(
        "chave", "janela_15min", "data", "cluster_id", "cidade_id", "cmts_id",
        "online", "offline", "total", "taxa_offline", "linha_zerada",
        "ts", "_arquivo", "_ingestao")
    return silver, quarentena
