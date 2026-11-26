"""Gerador de dados sintéticos de status de modems HFC.

Cada CMTS (equipamento que atende os modems de uma região) é coletado a cada
15 minutos e reporta quantos modems estão online e offline. O gerador produz
um CSV por dia, como chegaria de um sistema de coleta, e injeta de propósito
os problemas que aparecem na operação real:

- horário com segundos "quebrados" (coleta não cai exatamente em :00/:15/:30/:45);
- linhas zeradas (online = offline = 0: falha de coleta, não queda real);
- quedas totais (CMTS inteiro offline por algumas coletas);
- linhas duplicadas dentro do mesmo arquivo;
- registros atrasados (leituras do dia anterior chegando no arquivo do dia);
- um arquivo reenviado com parte dos valores corrigidos;
- registros inválidos (horário malformado, CMTS vazio, valor negativo ou texto).

Os parâmetros estatísticos vêm de ``conf/perfil_sintetico.json``.
"""
import bisect
import csv
import json
import os
import random
from datetime import date, datetime, timedelta

CABECALHO = ["ts", "cluster_id", "cidade_id", "cmts_id", "online", "offline"]


def _amostra_quantis(rng, quantis, valores):
    """Sorteia um valor da distribuição descrita por quantis (interpolação linear)."""
    u = rng.random()
    i = min(max(bisect.bisect_right(quantis, u), 1), len(quantis) - 1)
    q0, q1 = quantis[i - 1], quantis[i]
    v0, v1 = valores[i - 1], valores[i]
    return v0 + (v1 - v0) * (u - q0) / (q1 - q0)


def _topologia(rng, perfil, n_cmts, n_clusters, n_cidades):
    q = perfil["quantis"]
    cidades = {c: rng.randint(1, n_clusters) for c in range(1, n_cidades + 1)}
    cmts = []
    for i in range(1, n_cmts + 1):
        cidade = rng.randint(1, n_cidades)
        cmts.append({
            "cmts_id": 1000 + i,
            "cidade_id": cidade,
            "cluster_id": cidades[cidade],
            "modems": max(50, int(_amostra_quantis(rng, q, perfil["modems_por_cmts_quantis"]))),
            "taxa_off": _amostra_quantis(rng, q, perfil["taxa_offline_base_por_cmts_quantis"]),
            # ignora a cauda inferior (CMTS desativados no meio do mês)
            "presenca": _amostra_quantis(rng, q[1:], perfil["presenca_cmts_por_coleta_quantis"][1:]),
            "queda_restante": 0,
        })
    return cmts


def _leituras_do_dia(rng, perfil, cmts, dia):
    intervalo = perfil["intervalo_coleta_min"]
    fator_hora = perfil["fator_offline_por_hora"]
    p_zerada = perfil["taxa_linhas_zeradas"]
    p_inicio_queda = perfil["taxa_queda_total"] / 4  # quedas duram ~4 coletas
    linhas = []
    inicio = datetime.combine(dia, datetime.min.time())
    for k in range(24 * 60 // intervalo):
        ts = inicio + timedelta(minutes=k * intervalo)
        for c in cmts:
            if rng.random() > c["presenca"]:
                continue
            total = max(1, int(c["modems"] * rng.gauss(1, 0.01)))
            if c["queda_restante"] == 0 and rng.random() < p_inicio_queda:
                c["queda_restante"] = rng.randint(1, 8)
            if c["queda_restante"] > 0:
                c["queda_restante"] -= 1
                online, offline = 0, total
            elif rng.random() < p_zerada:
                online, offline = 0, 0
            else:
                taxa = min(1.0, c["taxa_off"] * fator_hora[ts.hour] * rng.lognormvariate(0, 0.3))
                offline = int(round(total * taxa))
                online = total - offline
            ts_real = ts + timedelta(seconds=rng.randint(0, 40))
            linhas.append([ts_real.strftime("%Y-%m-%d %H:%M:%S"), c["cluster_id"],
                           c["cidade_id"], c["cmts_id"], online, offline])
    return linhas


def _corromper(rng, linha):
    linha = list(linha)
    tipo = rng.choice(["ts", "cmts", "negativo", "texto"])
    if tipo == "ts":
        linha[0] = linha[0].replace(":", "h", 1)
    elif tipo == "cmts":
        linha[3] = ""
    elif tipo == "negativo":
        linha[5] = -abs(int(linha[5]) + 1)
    else:
        linha[4] = "N/A"
    return linha


def _gravar(caminho, linhas):
    with open(caminho, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(CABECALHO)
        w.writerows(linhas)


def gerar(destino, perfil_json, mes="2026-10", dias_extras=2, n_cmts=60,
          n_clusters=6, n_cidades=20, semente=42):
    """Gera os CSVs diários do mês informado (mais alguns dias do mês seguinte).

    Retorna um resumo com o que foi injetado, útil para conferir o pipeline.
    """
    rng = random.Random(semente)
    perfil = json.load(open(perfil_json, encoding="utf-8"))
    os.makedirs(destino, exist_ok=True)
    cmts = _topologia(rng, perfil, n_cmts, n_clusters, n_cidades)

    ano, m = map(int, mes.split("-"))
    primeiro = date(ano, m, 1)
    proximo = date(ano + m // 12, m % 12 + 1, 1)
    dias = [primeiro + timedelta(d) for d in range((proximo - primeiro).days + dias_extras)]

    resumo = {"arquivos": 0, "linhas": 0, "duplicadas": 0, "atrasadas": 0,
              "invalidas": 0, "reenvio_corrigidas": 0}
    atrasadas = []
    dia_reenvio = dias[len(dias) // 2]
    for dia in dias:
        linhas = _leituras_do_dia(rng, perfil, cmts, dia)
        # 1% das leituras do dia só chegam no arquivo do dia seguinte
        rng.shuffle(linhas)
        corte = len(linhas) // 100
        hoje, amanha = linhas[corte:] + atrasadas, linhas[:corte]
        resumo["atrasadas"] += len(atrasadas)
        atrasadas = amanha
        # duplicadas exatas (0,5%) e inválidas (0,05%)
        dup = rng.sample(hoje, len(hoje) // 200)
        inval = [_corromper(rng, l) for l in rng.sample(hoje, max(1, len(hoje) // 2000))]
        hoje = hoje + dup + inval
        hoje.sort(key=lambda l: str(l[0]))
        _gravar(os.path.join(destino, f"hfc_status_{dia:%Y%m%d}.csv"), hoje)
        resumo["arquivos"] += 1
        resumo["linhas"] += len(hoje)
        resumo["duplicadas"] += len(dup)
        resumo["invalidas"] += len(inval)
        if dia == dia_reenvio:
            # reenvio do mesmo dia com 2% das leituras corrigidas
            validas = [l for l in hoje if l not in inval]
            corrigir = rng.sample(validas, len(validas) // 50)
            reenvio = []
            for l in corrigir:
                l2 = list(l)
                l2[5] = int(l2[5]) + rng.randint(1, 20)
                l2[4] = max(0, int(l2[4]) - (l2[5] - int(l[5])))
                reenvio.append(l2)
            _gravar(os.path.join(destino, f"hfc_status_{dia:%Y%m%d}_reenvio.csv"), reenvio)
            resumo["arquivos"] += 1
            resumo["linhas"] += len(reenvio)
            resumo["reenvio_corrigidas"] = len(reenvio)
    return resumo
