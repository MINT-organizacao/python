
import pandas as pd
import boto3
import os
from io import BytesIO
from dotenv import load_dotenv
import time

load_dotenv()

NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")

#FUNCOES QUE MANDAM O CSV DO .JAR


def buscar_arquivos_silver():
    arquivos = []

    resposta = s3.get_paginator("list_objects_v2")

    for pagina in resposta.paginate(
        Bucket=NOME_BUCKET,
        Prefix="bucket-silver/empresa_"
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


def transformar_geral(dados):
    geral = dados.pivot_table( #pivot_table transforma dados em nome de colunas e valores dele embaixo
        index=["id_empresa", "id_hospital", "mac", "horario"],
        columns="componente",
        values="valor",
        aggfunc="first"
    ).reset_index()

    geral.columns.name = None

    return geral






def salvar_gold(dados, caminho_silver):
    if dados.empty:
        return

    partes = caminho_silver.split("/")

    empresa = int(dados["id_empresa"].iloc[0])
    hospital = int(dados["id_hospital"].iloc[0])

    mac = partes[3]
    ano = partes[4]
    mes = partes[5]
    dia = partes[6]
    arquivo = partes[7].replace(".csv", ".json")

    nome_arquivo = f"hospital_{hospital}_{mac}_{arquivo}"

    caminho_gold = f"bucket-gold/empresa_{empresa}/geral/{ano}/{mes}/{dia}/{nome_arquivo}"

    # verifica se ja existe na Gold
    try:
        s3.head_object(
            Bucket=NOME_BUCKET,
            Key=caminho_gold
        )
        return

    except s3.exceptions.ClientError as erro:
        if erro.response["Error"]["Code"] not in ["404", "NoSuchKey", "NotFound"]:
            raise

    # transforma os componentes em colunas
    geral = transformar_geral(dados)

    # converte para JSON
    json = geral.to_json(
        orient="records",
        force_ascii=False,
        indent=4
    )

    # salva na Gold
    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=caminho_gold,
        Body=json.encode("utf-8"),
        ContentType="application/json"
    )

    print("Salvo na Gold:", caminho_gold)





if __name__ == "__main__":

    while True:
        print("Iniciando Silver to Gold...")

        try:
            arquivos = buscar_arquivos_silver()

            for caminho in arquivos:
                dados = ler_arquivo_silver(caminho)
                salvar_gold(dados, caminho)

            print("Silver to Gold finalizado!")

        except Exception as erro:
            print("erro no Silver to Gold:", erro)

        time.sleep(60)



