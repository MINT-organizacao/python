import io
import os
import boto3
import pandas as pd
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

# Definição correta baseada no seu console AWS
NOME_DO_BUCKET = "amzn-s3-bucket-0110"
PREFIXO_BRONZE = "bucket-bronze/"

def extrair_id_empresa(nome_arquivo):
    try:
        numeros = nome_arquivo.split('-')[0]
        return int(numeros)
    except Exception:
        return None

def processar_camada_bronze():
    s3_client = boto3.client(
        's3',
        aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
        aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
        aws_session_token=os.getenv('AWS_SESSION_TOKEN'),
        region_name=os.getenv('AWS_DEFAULT_REGION')
    )

    try:
        # aponta o bucket real e filtra pelo bronze
        resposta = s3_client.list_objects_v2(Bucket=NOME_DO_BUCKET, Prefix=PREFIXO_BRONZE)
        
        if 'Contents' not in resposta:
            print(f"Nenhum arquivo encontrado na pasta {PREFIXO_BRONZE}.")
            return

        for objeto in resposta['Contents']:
            chave_s3 = objeto['Key']
            tamanho_arquivo = objeto['Size']
                
            nome_arquivo = os.path.basename(chave_s3)
            print(f"\n--- Tratando arquivo Bronze: {chave_s3} ---")

            # arquivo tiver 0 bytes pula 
            if tamanho_arquivo == 0:
                print(f"Aviso: O arquivo {nome_arquivo} está totalmente vazio (0 bytes). Pulando...")
                continue

            #um erro em um arquivo não pare o script inteiro
            try:
                resposta_objeto = s3_client.get_object(Bucket=NOME_DO_BUCKET, Key=chave_s3)
                conteudo_arquivo = resposta_objeto['Body'].read()

                df = pd.read_csv(io.BytesIO(conteudo_arquivo), sep=';')

                # limpa linhas totalmente vazias
                df = df.dropna(how='all') 
                
                if df.empty:
                    print(f"Arquivo {nome_arquivo} ficou vazio após a limpeza. Pulando...")
                    continue

                # substitui nulos por 0
                df = df.fillna(0) 
                
                # adiciona o id_empresa
                id_empresa = extrair_id_empresa(nome_arquivo)
                df['id_empresa'] = id_empresa 

                # separa horário em data e hora
                df['horario'] = df['horario'].astype(str)
                df['data'] = df['horario'].str.split(' ').str[0]
                df['hora'] = df['horario'].str.split(' ').str[1]
                # exclui a coluna original
                df = df.drop(columns=['horario']) 
                # formata MAC
                df['mac'] = df['mac'].astype(str).str.upper().str.replace(':', '') 
                # remove em branco
                df['uptime'] = df['uptime'].astype(str).str.strip() 

                data_atual = datetime.now()
                ano = data_atual.strftime('%Y')
                mes = data_atual.strftime('%m')
                dia = data_atual.strftime('%d')
                
                #novo nome de saída na Silver
                mac_atual = df['mac'].iloc[0] if not df.empty else "sem_mac"
                hora_atual = datetime.now().strftime('%H-%M-%S')
                
                nome_arquivo_saida = f"{id_empresa}-{mac_atual}-{hora_atual}.csv"
                
                # salva dentro da pasta bucket-silver
                caminho_s3_silver = f"bucket-silver/{ano}/{mes}/{dia}/{nome_arquivo_saida}"
                buffer_csv = io.StringIO()
                df.to_csv(buffer_csv, sep=';', index=False, header=True)
                
                print(f"Enviando arquivo para s3://{NOME_DO_BUCKET}/{caminho_s3_silver}")
                s3_client.put_object(
                    Bucket=NOME_DO_BUCKET,
                    Key=caminho_s3_silver,
                    Body=buffer_csv.getvalue()
                )
                print("upload ok")

            except Exception as erro_arquivo:
                print(f"Erro inesperado no arquivo {nome_arquivo}: {erro_arquivo}")

    except Exception as e:
        print(f"Erro geral no processo: {e}")

if __name__ == '__main__':
    processar_camada_bronze()
