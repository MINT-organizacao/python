# =============================================================================
# SILVER TO GOLD - VISÃO FINANCEIRA (RICARDO FONTES)
# -----------------------------------------------------------------------------
# Etapa 1: resume cada dia da Silver de monitoramento num CSV pequeno
#          (pico, média, máximo e último valor de cada componente por terminal).
#          Dia que já tem resumo não é lido de novo (só o dia de hoje é refeito).
# Etapa 2: com os resumos dos últimos 90 dias + o catálogo de preços do MySQL,
#          calcula tudo o que a dashboard do Ricardo mostra e salva um JSON
#          por empresa na Gold. Os textos da tela ficam no front.
# =============================================================================

import pandas as pd
import boto3
import os
import time
from io import BytesIO
from datetime import date, timedelta
from pathlib import Path
from dotenv import load_dotenv
import mysql.connector

BASE = Path(__file__).resolve().parents[2]
load_dotenv(BASE / ".env")

NOME_BUCKET = os.getenv("NOME_BUCKET")
PREFIXO_SILVER = os.getenv("SILVER_PREFIX_FINAN", "bucket-silver/")
s3 = boto3.client("s3")

GOLD_RESUMO = "bucket-gold/monitoramento/financeiro/resumo_diario"
GOLD_PAINEL = "bucket-gold/monitoramento/dashboard-financeiro"

# regras de negócio (spec da visão financeira)
JANELA_DIAS = 90
FOLGA = 0.30
LIMITE = 85
ALERTA = 70
HORIZONTE_MESES = 6
MIN_SEMANAS_REGRESSAO = 4
MULTIPLO_RAM_GB = 8

# identificador do componente no banco (componente_monitorado.identificador)
COMPONENTES = {
    "cpu_pct": "cpu_usada_pct",
    "ram_pct": "memoria_usada_pct",
    "disco_pct": "disco_usado_pct",
    "cpu_threads": "quantidade_nucleos",
    "ram_total_gb": "memoria_total_gb",
    "disco_total_gb": "disco_total_gb",
}


# -----------------------------------------------------------------------------
# BANCO
# -----------------------------------------------------------------------------

def conectar_banco():
    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE")
    )

    return conexao


def buscar_equipamentos():
    conexao = conectar_banco()

    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute("select id, mac_address as mac, fk_empresa as id_empresa, fk_hospital as id_hospital from equipamento")
        equipamentos = cursor.fetchall()
        cursor.close()

        return pd.DataFrame(equipamentos, columns=["id", "mac", "id_empresa", "id_hospital"])

    finally:
        conexao.close()


# -----------------------------------------------------------------------------
# ETAPA 1 - RESUMO DIÁRIO
# -----------------------------------------------------------------------------

def caminho_resumo(id_empresa, dia):
    return f"{GOLD_RESUMO}/empresa_{id_empresa}/{dia:%Y-%m-%d}.csv"


def prefixo_dia(prefixo, id_empresa, id_hospital, mac, dia):
    mac = mac.replace(":", "-")  # na Silver o caminho usa "-", a coluna mac continua com ":"
    return f"{prefixo}empresa_{id_empresa}/hospital_{id_hospital}/{mac}/{dia:%Y}/{dia:%m}/{dia:%d}/"


def ler_arquivo_silver(caminho):
    resposta = s3.get_object(Bucket=NOME_BUCKET, Key=caminho)

    return pd.read_csv(BytesIO(resposta["Body"].read()), sep=";")


def arquivo_existe(caminho):
    try:
        s3.head_object(Bucket=NOME_BUCKET, Key=caminho)
        return True

    except s3.exceptions.ClientError as erro:
        if erro.response["Error"]["Code"] in ["404", "NoSuchKey", "NotFound"]:
            return False
        raise


def resumir_dia(dados):
    dados = dados.copy()
    dados["horario"] = pd.to_datetime(dados["horario"], errors="coerce")
    dados["valor"] = pd.to_numeric(dados["valor"], errors="coerce")
    dados = dados.dropna(subset=["horario", "valor"]).sort_values("horario")

    resumo = dados.groupby(["id_empresa", "id_hospital", "mac", "componente"]).agg(
        pico=("valor", lambda valores: valores.quantile(0.95)),  # p95: um pico de 1 segundo não conta
        media=("valor", "mean"),
        maximo=("valor", "max"),
        ultimo=("valor", "last"),  # já está ordenado por horário
        amostras=("valor", "count"),
    ).reset_index()

    resumo.insert(3, "dia", dados["horario"].dt.strftime("%Y-%m-%d").iloc[0])

    return resumo


def atualizar_resumos(hoje):
    equipamentos = buscar_equipamentos()

    for id_empresa, terminais in equipamentos.groupby("id_empresa"):
        for i in range(JANELA_DIAS):
            dia = hoje - timedelta(days=i)
            caminho = caminho_resumo(id_empresa, dia)

            # dia passado com resumo pronto não muda mais; hoje ainda está acontecendo
            if dia < hoje and arquivo_existe(caminho):
                continue

            partes = []
            for _, terminal in terminais.iterrows():
                prefixo = prefixo_dia(PREFIXO_SILVER, id_empresa, terminal["id_hospital"], terminal["mac"], dia)

                for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=NOME_BUCKET, Prefix=prefixo):
                    for objeto in pagina.get("Contents", []):
                        if objeto["Key"].endswith(".csv"):
                            partes.append(ler_arquivo_silver(objeto["Key"]))

            if not partes:
                continue

            resumo = resumir_dia(pd.concat(partes, ignore_index=True))

            s3.put_object(
                Bucket=NOME_BUCKET,
                Key=caminho,
                Body=resumo.to_csv(index=False, sep=";").encode("utf-8")
            )

            print("Resumo salvo:", caminho)
