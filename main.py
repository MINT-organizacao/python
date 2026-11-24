import os
import boto3
from datetime import datetime
from dotenv import load_dotenv

from etl.monitoring_.bronze import listar_arquivos, ler_arquivo, validar_arquivo
from etl.monitoring_.silver import silver
from etl.monitoring_.gold import gold

load_dotenv()


def criar_cliente_s3():
    return boto3.client(
        's3',
        aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
        aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
        aws_session_token=os.getenv('AWS_SESSION_TOKEN'),
        region_name=os.getenv('AWS_DEFAULT_REGION')
    )


def executar_pipeline():
    s3_client = criar_cliente_s3()

    resposta = listar_arquivos(s3_client)

    for objeto in resposta:
        chave_s3 = objeto['Key']
        nome_arquivo = os.path.basename(chave_s3)

        if not validar_arquivo(nome_arquivo):
            continue

        print(f"\n--- Tratando arquivo: {chave_s3} ---")

        try:
            # lê o arquivo
            df = ler_arquivo(s3_client, chave_s3)

            # trata e manda para a silver
            df, nome_saida, pasta_data = silver(
                s3_client, df, nome_arquivo, datetime.now()
            )

            # manda o json para a gold
            if df is not None:
                gold(s3_client, df, nome_saida, pasta_data)

        except Exception as erro:
            print(f"Erro no arquivo {nome_arquivo}: {erro}")


if __name__ == '__main__':
    executar_pipeline()