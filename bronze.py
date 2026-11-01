import io
import os
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

NOME_DO_BUCKET = os.getenv("NOME_BUCKET")
PREFIXO_BRONZE = "bucket-bronze/"


def listar_arquivos(s3_client):

    paginador = s3_client.get_paginator('list_objects_v2')

    arquivos = []

    for pagina in paginador.paginate(
        Bucket=NOME_DO_BUCKET,
        Prefix=PREFIXO_BRONZE
    ):
        for objeto in pagina.get('Contents', []):
            print(objeto['Key'])
            arquivos.append(objeto)

    return arquivos


def ler_arquivo(s3_client, chave_s3):

    arquivo = s3_client.get_object(
        Bucket=NOME_DO_BUCKET,
        Key=chave_s3
    )

    df = pd.read_csv(
        io.BytesIO(arquivo['Body'].read()),
        sep=';'
    )

    return df


def validar_arquivo(nome_arquivo):

    if not nome_arquivo.endswith('.csv'):
        print(f"Arquivo ignorado: {nome_arquivo}")
        return False

    return True
