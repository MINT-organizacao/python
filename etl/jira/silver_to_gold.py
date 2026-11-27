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

