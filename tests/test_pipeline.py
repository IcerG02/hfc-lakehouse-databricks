"""Testes das regras de negócio com DataFrames pequenos, montados à mão."""
import datetime as dt
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from pyspark.sql import SparkSession  # noqa: E402

from hfc_lakehouse import gold, silver  # noqa: E402

COLS = ["ts", "cluster_id", "cidade_id", "cmts_id", "online", "offline", "_arquivo", "_ingestao"]
T0 = dt.datetime(2026, 10, 1, 12, 0, 0)


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def bronze(spark, linhas):
    return spark.createDataFrame(linhas, COLS)


def test_registros_invalidos_vao_para_quarentena(spark):
    b = bronze(spark, [
        ("2026-10-01 12:00:05", "1", "1", "1001", "100", "2", "a.csv", T0),
        ("2026-10-01 12h00:05", "1", "1", "1001", "100", "2", "a.csv", T0),
        ("2026-10-01 12:15:05", "1", "1", "", "100", "2", "a.csv", T0),
        ("2026-10-01 12:30:05", "1", "1", "1001", "N/A", "2", "a.csv", T0),
        ("2026-10-01 12:45:05", "1", "1", "1001", "100", "-3", "a.csv", T0),
    ])
    s, q = silver.transformar(b)
    assert s.count() == 1
    motivos = sorted(r.motivo for r in q.collect())
    assert motivos == ["cmts_ausente", "contagem_invalida", "contagem_negativa", "horario_invalido"]


def test_dedup_mantem_reenvio(spark):
    b = bronze(spark, [
        ("2026-10-01 12:00:05", "1", "1", "1001", "100", "2", "hfc_status_20261001.csv", T0),
        ("2026-10-01 12:00:05", "1", "1", "1001", "100", "2", "hfc_status_20261001.csv", T0),
        ("2026-10-01 12:00:05", "1", "1", "1001", "95", "7", "hfc_status_20261001_reenvio.csv", T0),
    ])
    s, _ = silver.transformar(b)
    linhas = s.collect()
    assert len(linhas) == 1
    assert (linhas[0].online, linhas[0].offline) == (95, 7)


def test_alinha_janela_de_15_min(spark):
    b = bronze(spark, [("2026-10-01 12:14:59", "1", "1", "1001", "10", "0", "a.csv", T0)])
    s, _ = silver.transformar(b)
    assert s.selectExpr("cast(janela_15min AS string) AS j").first().j == "2026-10-01 12:00:00"


def test_linha_zerada_fica_fora_da_media_horaria(spark):
    b = bronze(spark, [
        ("2026-10-01 12:00:00", "1", "1", "1001", "100", "0", "a.csv", T0),
        ("2026-10-01 12:15:00", "1", "1", "1001", "0", "0", "a.csv", T0),
    ])
    s, _ = silver.transformar(b)
    h = gold.por_hora(s).first()
    assert (h.coletas, h.linhas_zeradas, h.online_medio) == (2, 1, 100)


def test_semana_iso_pertence_ao_mes_da_segunda_feira(spark):
    # 2026-09-28 é segunda-feira; a semana vai até 04/10 e deve contar só em setembro
    dias = [(dt.date(2026, 9, 28) + dt.timedelta(d), 1001, 1, 1, 100, 1) for d in range(7)]
    dia = spark.createDataFrame(dias, "data date, cmts_id int, cluster_id int, cidade_id int, "
                                      "online_medio long, offline_medio long")
    sem = gold.por_semana(dia).collect()
    assert len(sem) == 1
    assert sem[0].mes_referencia == "2026-09"
    assert sem[0].semana_inicio == dt.date(2026, 9, 28)
