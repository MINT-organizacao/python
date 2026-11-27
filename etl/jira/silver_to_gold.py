import pandas as pd
import numpy as np #Calcular a previsão por regressão linear
import json
import boto3
import os
import mysql.connector

from pathlib import Path
from dotenv import load_dotenv
from io import StringIO #ler CSV sem precisar baixá-lo na máquina


BASE = Path(__file__).resolve().parents[2]
load_dotenv(BASE / ".env")

NOME_BUCKET = os.getenv("NOME_BUCKET")

s3 = boto3.client("s3")

SILVER = "bucket-silver/jira/chamados_jira.csv"
GOLD = "bucket-gold/jira/"


def ler_silver():
    resposta = s3.get_object(
        Bucket=NOME_BUCKET,
        Key=SILVER
    )

    csv = resposta["Body"].read().decode("utf-8")

    df = pd.read_csv(
        StringIO(csv),
        sep=";",
        dtype={"mac": "string"}
    )

    return df


def buscar_contratos():

    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database="db_mint"
    )

    cursor = conexao.cursor(dictionary=True)

    cursor.execute("select equipamento.mac_address as mac, equipamento.fk_empresa as id_empresa, hospital.id as id_hospital, hospital.nome as hospital, sla_contrato.id as id_contrato, sla_contrato.valor_contrato, sla_contrato.data_inicio, sla_contrato.data_fim, sla_regra.tipo AS sla, sla_regra.limite, sla_regra.unidade, sla_regra.multa_quebra, sla_regra.multa_hora from equipamento join hospital on equipamento.fk_hospital = hospital.id join sla_contrato on sla_contrato.fk_hospital = hospital.id and sla_contrato.fk_empresa = equipamento.fk_empresa join sla_regra on sla_regra.fk_contrato = sla_contrato.id;")

    dados = cursor.fetchall()

    cursor.close()
    conexao.close()

    return pd.DataFrame(dados)


def cruzar_dados(chamados, contratos):

    chamados["mac"] = chamados["mac"].astype("string").str.strip().str.upper()
    contratos["mac"] = contratos["mac"].astype("string").str.strip().str.upper()

    chamados = chamados.dropna(subset=["mac"])
    contratos = contratos.dropna(subset=["mac"])

    df = chamados.merge(contratos, on="mac", how="inner")

    return df


def calcular_slas(df):

    df["data_abertura"] = pd.to_datetime(
        df["data_abertura"], format="mixed", utc=True
    )

    df["data_resolucao"] = pd.to_datetime(
        df["data_resolucao"], format="mixed", utc=True
    )

    df["data_inicio"] = pd.to_datetime(df["data_inicio"])
    df["data_fim"] = pd.to_datetime(df["data_fim"])

    abertura = df["data_abertura"].dt.tz_convert(
        "America/Sao_Paulo"
    ).dt.tz_localize(None).dt.normalize()

    df = df[
        (abertura >= df["data_inicio"]) &
        (abertura <= df["data_fim"])
    ].copy()

    # seleciona sla 4 - tewmpo total
    df = df[df["sla"] == "SLA 4"].copy()

    # data hora atual
    agora = pd.Timestamp.now(tz="UTC")

    # ve se foi resolvido
    df["resolvido"] = df["data_resolucao"].notna()

    # se nn tiver data resolucao poe de agr
    df["data_final"] = df["data_resolucao"].fillna(agora)

    # calcula tempo total
    df["tempo_realizado_min"] = (
        df["data_final"] - df["data_abertura"]
).dt.total_seconds() / 60

    df["limite"] = pd.to_numeric(df["limite"])

    df["limite_min"] = df["limite"]

    df.loc[df["unidade"] == "horas", "limite_min"] = (
        df["limite"] * 60
    )

    df["sla_quebrada"] = df["tempo_realizado_min"] > df["limite_min"]

    df["situacao_sla"] = "Em andamento"

    df.loc[df["resolvido"] & ~df["sla_quebrada"], "situacao_sla"] = "Cumprida"

    df.loc[df["sla_quebrada"], "situacao_sla"] = "Quebrada"

    df["atraso_min"] = df["tempo_realizado_min"] - df["limite_min"]

    df.loc[df["atraso_min"] < 0, "atraso_min"] = 0

    df["atraso_horas"] = df["atraso_min"] / 60

    df["multa_quebra"] = pd.to_numeric(df["multa_quebra"])
    df["multa_hora"] = pd.to_numeric(df["multa_hora"]).fillna(0)

    # multa fixa
    df["valor_multa_fixa"] = 0.0

    df.loc[df["sla_quebrada"], "valor_multa_fixa"] = df["multa_quebra"]

    # multa por atraso
    df["valor_multa_atraso"] = df["atraso_horas"] * df["multa_hora"]

    # prejuízo total
    df["prejuizo"] = (
        df["valor_multa_fixa"] + df["valor_multa_atraso"]
).round(2)

    df["mes"] = df["data_abertura"].dt.tz_convert(
    "America/Sao_Paulo"
).dt.strftime("%Y-%m")

    return df


def gerar_kpis(df):

    prejuizo_total = df["prejuizo"].sum() #soma prejuizo total

    cumpridas = len(df[df["situacao_sla"] == "Cumprida"]) #quantas foram cumpridas

    quebradas = len(df[df["situacao_sla"] == "Quebrada"]) #quantas foram quebradas

    em_andamento = len(df[df["situacao_sla"] == "Em andamento"]) #Quantas em andamento

    total_avaliadas = cumpridas + quebradas #total de chamados

    percentual = None

    if total_avaliadas > 0:
        percentual = (cumpridas / total_avaliadas) * 100 #pega % pra kpi

    sla_mais_afetada = None

    if quebradas > 0:
        sla_mais_afetada = df[df["sla_quebrada"]]["sla"].value_counts().idxmax()

    return {
        "prejuizo_total": round(float(prejuizo_total), 2),
        "slas_cumpridas": cumpridas,
        "slas_quebradas": quebradas,
        "slas_em_andamento": em_andamento,
        "percentual_cumprimento": round(percentual, 2) if percentual is not None else None,
        "sla_mais_afetada": sla_mais_afetada
    }


def gerar_historico(df):

    historico = df.groupby("mes")["prejuizo"].sum()

    historico = historico.reset_index()

    historico = historico.sort_values("mes")

    historico["prejuizo"] = historico["prejuizo"].round(2)

    return historico.to_dict(orient="records")











