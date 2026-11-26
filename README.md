# Lakehouse de monitoramento de rede HFC com PySpark e Databricks

Pipeline de dados em arquitetura medalhão (Bronze, Silver, Gold) que transforma coletas de status de modems de uma rede de TV a cabo/internet HFC em indicadores de disponibilidade por equipamento, cluster e período.

O projeto reproduz, com dados sintéticos, problemas reais de um pipeline de telecom em produção: duplicidade, leituras atrasadas, reenvio de arquivos corrigidos, falhas de coleta e registros malformados.

## Arquitetura

```mermaid
flowchart LR
    A[CSVs diários<br/>Volume landing] -->|Auto Loader| B[(Bronze<br/>bronze_hfc_status)]
    B --> C{Validação}
    C -->|inválidos| Q[(Quarentena<br/>silver_hfc_quarentena)]
    C -->|válidos| S[(Silver<br/>silver_hfc_status)]
    S --> H[(gold_hfc_hora)]
    H --> D[(gold_hfc_dia)]
    D --> W[(gold_hfc_semana)]
    D --> M[(gold_hfc_mes)]
    D --> K[(gold_disponibilidade<br/>_cluster_dia)]
    B & S & Q & H & W --> QA[Checagens de qualidade<br/>qualidade_execucoes]
```

| Camada | Tabela | Conteúdo |
| --- | --- | --- |
| Bronze | `bronze_hfc_status` | CSVs como chegaram (tudo texto) + nome do arquivo e horário de ingestão |
| Silver | `silver_hfc_status` | Tipado, validado, alinhado à janela de 15 min e sem duplicidade |
| Silver | `silver_hfc_quarentena` | Registros inválidos com o motivo da rejeição |
| Gold | `gold_hfc_hora` / `_dia` / `_semana` / `_mes` | Médias de modems online/offline e taxa offline por CMTS |
| Gold | `gold_disponibilidade_cluster_dia` | % de disponibilidade por cluster e dia (visão de negócio) |
| Qualidade | `qualidade_execucoes` | Histórico das checagens de cada execução |

## Decisões de engenharia

- **Bronze lê tudo como texto.** Uma linha com `N/A` no lugar de um número não derruba a ingestão; a conversão acontece na Silver com `try_cast`.
- **Nada é descartado em silêncio.** Registros inválidos vão para a quarentena com o motivo (`horario_invalido`, `cmts_ausente`, `contagem_invalida`, `contagem_negativa`).
- **Deduplicação por chave de negócio.** A chave é o hash SHA-256 de (CMTS, janela de 15 min). Se a mesma leitura chega duas vezes, fica a mais recente; assim um arquivo reenviado com correções substitui o original.
- **Dados atrasados vão para o dia certo.** A partição é pela data da leitura, não pela data do arquivo. Leituras que chegam no arquivo do dia seguinte entram no dia em que aconteceram.
- **Linha zerada é falha de coleta, não queda.** Leituras com online = offline = 0 são contadas à parte e ficam fora das médias, para não puxar a disponibilidade para baixo.
- **Média, não soma.** Dia, semana e mês agregam a média das horas: um CMTS com menos de 24 horas de dados num dia não fica subestimado.
- **Semana ISO sem dupla contagem.** A semana começa na segunda-feira e pertence ao mês em que a segunda-feira cai (`mes_referencia`). Uma semana que atravessa a virada do mês não aparece em dois meses.
- **Qualidade que falha o job.** As checagens reconciliam as camadas (bronze = silver + quarentena + duplicadas) e validam as regras. Se alguma falhar, o notebook gera erro e o Job aparece como falho no monitoramento.

## Dados

Os dados são **sintéticos**, gerados por `src/hfc_lakehouse/gerador.py`. Os parâmetros em `conf/perfil_sintetico.json` (distribuição de modems por CMTS, taxa offline, padrão horário, frequência de falhas) foram calibrados a partir de estatísticas agregadas de uma operação HFC real, **sem nenhum identificador, IP, localização ou dado de cliente**.

O gerador cria um CSV por dia (um mês + 2 dias) para 60 CMTS e injeta de propósito:

| Problema injetado | Volume aproximado | Tratamento no pipeline |
| --- | --- | --- |
| Horário com segundos "quebrados" | todas as linhas | Alinhamento à janela de 15 min |
| Duplicadas no mesmo arquivo | 0,5% | Deduplicação por chave |
| Arquivo reenviado com correções | 1 arquivo | Fica a versão mais recente |
| Leituras atrasadas (chegam no arquivo seguinte) | 1% | Particionamento pela data da leitura |
| Linhas zeradas (falha de coleta) | 1,3% | Marcadas e fora das médias |
| Quedas totais de CMTS | raras | Mantidas: são eventos reais |
| Registros malformados | 0,05% | Quarentena com motivo |

## Como rodar no Databricks Free Edition

1. Crie uma conta gratuita em [databricks.com/learn/free-edition](https://www.databricks.com/learn/free-edition).
2. No workspace, vá em **Workspace → Create → Git folder** e cole a URL deste repositório.
3. Abra a pasta `notebooks/` e rode, em ordem: `00_setup`, `01_gerar_dados`, `02_bronze`, `03_silver`, `04_gold`, `05_qualidade` e `06_analises`.
4. (Opcional) Crie um **Job** em **Jobs & Pipelines → Create job** com as tarefas `02_bronze → 03_silver → 04_gold → 05_qualidade`, uma dependendo da anterior. Rode `01_gerar_dados` de novo com outro mês (`mes="2026-11"`) e execute o Job: o Auto Loader só processa os arquivos novos.
5. Para recomeçar do zero, rode `99_reset`.

## Como rodar localmente

Requer Python 3.10+ e Java 17+.

```bash
pip install -r requirements-dev.txt
python run_local.py        # gera os dados e roda o pipeline inteiro (tabelas em dados/lakehouse/)
python -m pytest tests     # testes das regras de negócio
```

Localmente as tabelas são gravadas em Parquet e a Bronze é lida em lote; no Databricks são tabelas Delta e a Bronze usa Auto Loader. A lógica de transformação é a mesma nos dois ambientes.

Saída esperada das checagens:

```
OK    reconciliacao_bronze_silver: bronze=103145 silver=102556 quarentena=33 duplicadas_removidas=556
OK    silver_chave_unica: chaves=102556 linhas=102556
OK    silver_sem_nulos_criticos: linhas_com_nulo=0
OK    quarentena_abaixo_de_1pct: 0.0320% das linhas
OK    gold_hora_ate_4_coletas: max_coletas=4
OK    gold_taxa_offline_entre_0_e_1: linhas_fora=0
OK    gold_semana_em_um_unico_mes: semanas_duplicadas=0
```

As 556 duplicadas removidas batem com o que o gerador injetou (495 duplicadas + 61 leituras corrigidas no reenvio).

## Estrutura

```
conf/perfil_sintetico.json     parâmetros do gerador
src/hfc_lakehouse/
    config.py                  caminhos e gravação (Delta no Databricks, Parquet local)
    gerador.py                 dados sintéticos com problemas injetados
    bronze.py                  ingestão (Auto Loader / lote)
    silver.py                  tipagem, validação, quarentena, deduplicação
    gold.py                    agregações hora/dia/semana/mês e disponibilidade
    qualidade.py               checagens entre camadas
    pipeline.py                etapas chamadas pelos notebooks
notebooks/                     notebooks Databricks (formato .py)
tests/                         testes das regras com pytest
run_local.py                   execução local completa
```

## Próximos passos

- Trocar o `overwrite` da Silver e da Gold por `MERGE` incremental, reprocessando só os dias afetados por arquivos novos.
- Migrar as etapas para **Lakeflow Declarative Pipelines** com *expectations* de qualidade.
- Publicar um painel no Databricks SQL a partir de `gold_disponibilidade_cluster_dia`.
