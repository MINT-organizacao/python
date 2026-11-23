
import pandas as pd
import boto3
import os
from io import BytesIO
from dotenv import load_dotenv

load_dotenv()

NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")


def buscar_arquivos_silver():
    arquivos = []

    resposta = s3.get_paginator("list_objects_v2")

    for pagina in resposta.paginate(
        Bucket=NOME_BUCKET,
        Prefix="bucket-silver/"
    ):
        for objeto in pagina.get("Contents", []):
            caminho = objeto["Key"]

            if caminho.endswith(".csv"):
                arquivos.append(caminho)

    return arquivos



def ler_arquivo_silver(caminho):
    resposta = s3.get_object(
        Bucket=NOME_BUCKET,
        Key=caminho
    )

    dados = pd.read_csv(
        BytesIO(resposta["Body"].read()),
        sep=";"
    )

    return dados
