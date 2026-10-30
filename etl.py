import io
import os
import boto3
import pandas as pd
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

NOME_DO_BUCKET = "amzn-s3-bucket-0110"
PREFIXO_BRONZE = "bucket-bronze/"

# colunas de cada componente (iguais ao header do escrita.py)
COLUNAS_CPU = ['cpu_usada_pct', 'quantidade_nucleos', 'frequencia_cpu_ghz', 'processos_cpu']
COLUNAS_MEMORIA = ['memoria_total_gb', 'memoria_usada_pct', 'memoria_disponivel_gb']
COLUNAS_DISCO = ['disco_total_gb', 'disco_usado_gb', 'disco_disponivel_gb', 'disco_usado_pct']
COLUNAS_REDE = ['bytes_enviados', 'bytes_recebidos', 'erros_entrada', 'erros_saida', 'pacotes_descartados']
COLUNAS_UPTIME = ['uptime']


def criar_cliente_s3():
    return boto3.client(
        's3',
        aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
        aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
        aws_session_token=os.getenv('AWS_SESSION_TOKEN'),
        region_name=os.getenv('AWS_DEFAULT_REGION')
    )


def extrair_id_empresa(nome_arquivo):
    try:
        numeros = nome_arquivo.split('-')[0]
        return int(numeros)
    except Exception:
        return None


def validar_componente(df, nome, colunas):
    total_linhas = len(df)
    total_celulas = total_linhas * len(colunas)
    qtd_nulos = df[colunas].isnull().sum().sum()

    if qtd_nulos == total_celulas:
        print(f"{nome} não é monitorado")
        return True

    if qtd_nulos == 0:
        return True
    print(f"{nome} tem vazio erro")
    return False


def validar_colunas(df):
    if df['horario'].isnull().sum() > 0:
        print("ERRO: a coluna horario tem valores vazios")
        return False
    if df['mac'].isnull().sum() > 0:
        print("ERRO: a coluna mac tem valores vazios")
        return False


    if validar_componente(df, "cpu", COLUNAS_CPU) == False:
           return False
    if validar_componente(df, "memoria", COLUNAS_MEMORIA) == False:
           return False
    if validar_componente(df, "disco", COLUNAS_DISCO) == False:
          return False
    if validar_componente(df, "rede", COLUNAS_REDE) == False:
          return False
    if validar_componente(df, "uptime", COLUNAS_UPTIME) == False:
         return False
    return True


#Silver
def silver(s3_client, df, nome_arquivo, data_atual):
    # limpa linha  vazia
    df = df.dropna(how='all')
    if df.empty:
        print(f"{nome_arquivo} ficou vazio")
        return None, None, None

    if validar_colunas(df) == False:
        print(f"{nome_arquivo} erro colunas")
        return None, None, None

    id_empresa = extrair_id_empresa(nome_arquivo)
    if id_empresa is None:
        print(f"Erro id empresa{nome_arquivo}.")
        return None, None, None
    df['id_empresa'] = id_empresa
    df['horario'] = df['horario'].astype(str)
    df['data'] = df['horario'].str.split(' ').str[0]
    df['hora'] = df['horario'].str.split(' ').str[1]
    df = df.drop(columns=['horario'])

    df['mac'] = df['mac'].astype(str).str.upper().str.replace(':', '')

    if df['uptime'].isnull().sum() == 0:
        df['uptime'] = df['uptime'].astype(str).str.strip()




    ano = data_atual.strftime('%Y')
    mes = data_atual.strftime('%m')
    dia = data_atual.strftime('%d')
    hora_atual = data_atual.strftime('%H-%M-%S')
    mac_atual = df['mac'].iloc[0]
    nome_arquivo_saida = f"{id_empresa}-{mac_atual}-{hora_atual}.csv"
    pasta_data = f"{ano}/{mes}/{dia}"
    caminho_s3_silver = f"bucket-silver/{pasta_data}/{nome_arquivo_saida}"


    buffer_csv = io.StringIO()
    df.to_csv(buffer_csv, sep=';', index=False, header=True)

    print(f"arquivo /{NOME_DO_BUCKET}/{caminho_s3_silver}")
    s3_client.put_object(
        Bucket=NOME_DO_BUCKET,
        Key=caminho_s3_silver,
        Body=buffer_csv.getvalue()
    )
    print("upload silver ok")

    return df, nome_arquivo_saida, pasta_data

# gold


def gold(s3_client, df, nome_arquivo_saida, pasta_data):
    conteudo_json = df.to_json(orient='records', force_ascii=False, indent=4)
    nome_arquivo_gold = nome_arquivo_saida.replace('.csv', '.json')
    caminho_s3_gold = f"bucket-gold/{pasta_data}/{nome_arquivo_gold}"

    print(f"envia /{NOME_DO_BUCKET}/{caminho_s3_gold}")
    s3_client.put_object(
        Bucket=NOME_DO_BUCKET,
        Key=caminho_s3_gold,
        Body=conteudo_json,
        ContentType='application/json'
    )
    print("upload gold ok")



def executar_pipeline():
    s3_client = criar_cliente_s3()

    resposta = s3_client.list_objects_v2(Bucket=NOME_DO_BUCKET, Prefix=PREFIXO_BRONZE)

    for objeto in resposta.get('Contents', []):
        chave_s3 = objeto['Key']
        nome_arquivo = os.path.basename(chave_s3)
        print(f"\n--- Tratando arquivo: {chave_s3} ---")

        try:
            # lê o arquivo
            arquivo = s3_client.get_object(Bucket=NOME_DO_BUCKET, Key=chave_s3)
            df = pd.read_csv(io.BytesIO(arquivo['Body'].read()), sep=';')

            # trata e manda para a silver
            df, nome_saida, pasta_data = silver(s3_client, df, nome_arquivo, datetime.now())

            # manda o json para a gold
            if df is not None:
                gold(s3_client, df, nome_saida, pasta_data)

        except Exception as erro:
            print(f"Erro no arquivo {nome_arquivo}: {erro}")


if __name__ == '__main__':
    executar_pipeline()