import pandas as pd
import json
import boto3
import os
from io import StringIO
import re

# Carrega o .env apenas na execução local
if not os.getenv("AWS_LAMBDA_FUNCTION_NAME"):
    from pathlib import Path
    from dotenv import load_dotenv

    BASE = Path(__file__).resolve().parents[2]
    load_dotenv(BASE / ".env")

NOME_BUCKET = os.getenv("NOME_BUCKET")

if not NOME_BUCKET:
    raise ValueError("Variável NOME_BUCKET não configurada!")

s3 = boto3.client("s3")
s3 = boto3.client("s3")

BRONZE = "bucket-bronze/jira/"
SILVER = "bucket-silver/jira/chamados_jira.csv"
SILVER_HISTORICO = "bucket-silver/jira/historico/"


def tratar_chamado(dados):

    chamado = dados["chamado"]
    campos = chamado["fields"]

    descricao = campos.get("summary") or ""

    mac = None

    resultado = re.search(
        r"\b(?:[0-9A-Fa-f]{2}[:-]?){5}[0-9A-Fa-f]{2}\b",
        descricao
    )

    if resultado:
        mac = resultado.group().upper()
        mac = mac.replace("-", "").replace(":", "")
        mac = ":".join(mac[i:i+2] for i in range(0, 12, 2))

    componente = None

    if "RAM" in descricao.upper():
        componente = "RAM"
    elif "CPU" in descricao.upper():
        componente = "CPU"
    elif "DISCO" in descricao.upper():
        componente = "Disco"
    elif "REDE" in descricao.upper():
        componente = "Rede"

    responsavel = campos.get("assignee")

    if responsavel:
        responsavel = responsavel.get("displayName")

    status = campos.get("status") or {}

    return {
        "id_chamado": chamado["key"],
        "mac": mac,
        "componente": componente,
        "descricao": descricao,
        "status": status.get("name"),
        "responsavel": responsavel,
        "data_abertura": campos.get("created"),
        "data_atualizacao": campos.get("updated"),
        "data_resolucao": campos.get("resolutiondate")
    }


def transformar():

    chamados = []

    # Lista arquivos da Bronze no S3
    resposta = s3.list_objects_v2(
        Bucket=NOME_BUCKET,
        Prefix=BRONZE
    )

    arquivos = resposta.get("Contents", [])

    for arquivo in arquivos:

        chave = arquivo["Key"]

        if not chave.endswith(".json"):
            continue

        if chave.endswith("last_sync.json"):
            continue

        # Lê JSON diretamente do S3
        resposta_json = s3.get_object(
            Bucket=NOME_BUCKET,
            Key=chave
        )

        dados = json.loads(
            resposta_json["Body"].read().decode("utf-8")
        )

        chamados.append(tratar_chamado(dados))

    if not chamados:
        print("Nenhum chamado encontrado na Bronze!")
        return

    df = pd.DataFrame(chamados)

    colunas_datas = [
        "data_abertura",
        "data_atualizacao",
        "data_resolucao"
    ]

    for coluna in colunas_datas:
        df[coluna] = pd.to_datetime(
            df[coluna],
            errors="coerce",
            utc=True
        )

    df["tempo_resolucao_min"] = (
        df["data_resolucao"] - df["data_abertura"]
    ).dt.total_seconds() / 60

    df = df.sort_values("data_atualizacao", na_position="first")

    df = df.drop_duplicates(
        subset=["id_chamado"],
        keep="last"
    )

    # converte DataFrame em CSV
    csv_buffer = StringIO()
    df.to_csv(csv_buffer, index=False, sep=";")

    # envia CSV Silver no S3
    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=SILVER,
        Body=csv_buffer.getvalue().encode("utf-8"),
        ContentType="text/csv"
    )

    # guarda o historico da silver
    agora = pd.Timestamp.now(tz="America/Sao_Paulo")
    horario = agora.strftime("%Y-%m-%d_%H-%M-%S")
    caminho_historico = SILVER_HISTORICO + f"{horario}.csv"

    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=caminho_historico,
        Body=csv_buffer.getvalue().encode("utf-8"),
        ContentType="text/csv"
    )

    print("Silver gerada:", SILVER)
    print("Historico salvo:", caminho_historico)
    print("Total de chamados:", len(df))


def lambda_handler(event, context):

    transformar()

    return {
        "statusCode": 200,
        "body": "Silver atualizada!"
    }


# if not os.getenv("AWS_LAMBDA_FUNCTION_NAME"):
#     BASE = Path(__file__).resolve().parents[2]
#     load_dotenv(BASE / ".env")

# NOME_BUCKET = os.getenv("NOME_BUCKET")
# s3 = boto3.client("s3")