import pandas as pd
import boto3
import os
from io import BytesIO
from dotenv import load_dotenv

load_dotenv()

NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")

def buscar_arquivos_bronze():
    arquivos = []

    resposta = s3.get_paginator("list_objects_v2")

    for pagina in resposta.paginate(
        Bucket=NOME_BUCKET,
        Prefix="bucket-bronze/"
    ):
        for objeto in pagina.get("Contents", []):
            if objeto["Key"].endswith(".csv"):
                arquivos.append(objeto["Key"])

    return arquivos



def tratar_dados(caminho_csv):
    arquivo = s3.get_object(Bucket=NOME_BUCKET, Key=caminho_csv)

    df = pd.read_csv(BytesIO(arquivo["Body"].read()), sep=";") #le o csv e tranforma em data.frame

    df = df.melt(
        id_vars=["mac", "horario"], #colunas que vao ser fixas
        var_name="componente", #nome da coluna que guarda o comp
        value_name="valor" #nome da coluna que guarda valor
    )

    df["horario"] = pd.to_datetime(df["horario"], errors="coerce") #deixa horario padrao
    df["valor"] = pd.to_numeric(df["valor"], errors="coerce") #garante q tudo é numero

    df = df.dropna() #remove coleta invalida
    df = df.drop_duplicates() #remove duplicado

    return df

def arquivo_ja_processado(caminho_bronze):
    caminho_silver = caminho_bronze.replace(
        "bucket-bronze/", "bucket-silver/"
    )

    try:
        s3.head_object( #verifica se o arquivo ja existe no silver
            Bucket=NOME_BUCKET,
            Key=caminho_silver
        )
        return True

    except s3.exceptions.ClientError as erro:
        if erro.response["Error"]["Code"] == "404":
            return False
        raise



