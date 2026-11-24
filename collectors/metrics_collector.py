import pandas as pd # pip install pandas
import psutil # pip install psutil
import time
import boto3  
import mysql.connector
from datetime import datetime, timedelta  # pip install datetime
from getmac import get_mac_address # pip install getmac
import os
import io
from dotenv import load_dotenv

load_dotenv() 

NOME_BUCKET = os.getenv("NOME_BUCKET")

def buscar_id_empresa(mac_address):
    id_empresa = "Não Encontrado"

    try:
        conexao = mysql.connector.connect(
            host=os.getenv("DB_HOST"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"),
            database=os.getenv("DB_DATABASE"),
        )

        cursor = conexao.cursor()

        query = "SELECT fk_empresa FROM equipamento WHERE LOWER(mac_address) = %s LIMIT 1"

        cursor.execute(query, (mac_address.lower(),))

        resultado = cursor.fetchone()

        if resultado:
            id_empresa = resultado[0]  

    except mysql.connector.Error:
        print(f"Erro ao conectar ou consultar o MySQL")
        id_empresa = "Erro na Busca"

    finally:
        if 'conexao' in locals() and conexao.is_connected():
            cursor.close()
            conexao.close()

    return id_empresa

def buscar_componentes(mac_address, id_empresa):
    componentes = [] 

    try:
        conexao = mysql.connector.connect(
            host=os.getenv("DB_HOST"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"),
            database=os.getenv("DB_DATABASE"),
        )
        cursor = conexao.cursor()

        query = "select cm.identificador, cm.comando from componente_monitorado cm join equip_comp ec on cm.id = ec.fk_componente join equipamento eq on ec.fk_equipamento = eq.id where lower(eq.mac_address) = %s and ec.situacao = 'ativo' and eq.fk_empresa = %s;"
        cursor.execute(query, (mac_address.lower(), id_empresa))

        componentes = cursor.fetchall()

    except mysql.connector.Error as erro:
        print(f"Erro ao conectar ou consultar o MySQL: {erro}")
        raise

    finally:
        if 'conexao' in locals() and conexao.is_connected():
            cursor.close()
            conexao.close()

    return componentes

mac_atual = get_mac_address().replace("-", ":").upper()
print(f"mac '{mac_atual}'")
 
id_empresa = buscar_id_empresa(mac_atual)
hora = datetime.now().strftime("%d-%m-%y_%H-%M-%S")

if not isinstance(id_empresa, int):
    print(
        f"equipamento {mac_atual} não possui empresa cadastrada."
    )

componentes = buscar_componentes(mac_atual, id_empresa)
# print("Empresa:", id_empresa)
# print("Componentes:", componentes)

def capturar(comando):
    return eval(comando)()
lista_dados = []


for x in range(5):

    time.sleep(2)

    dados = {
        "mac": mac_atual,
        "horario": datetime.now()
    }

    for identificador, comando in componentes:
        dados[identificador] = capturar(comando)

    lista_dados.append(dados)

dados = pd.DataFrame(lista_dados)
 
data_atual = datetime.now()
ano = data_atual.strftime("%Y") 
mes = data_atual.strftime("%m")  
dia = data_atual.strftime("%d")  
nome = "bucket-bronze"
 
prefixo_s3 = f"{nome}/{ano}/{mes}/{dia}"
nome_arquivo = f"{id_empresa}-{mac_atual}-{hora}.csv"
caminho_s3 = f"{prefixo_s3}/{nome_arquivo}"
diretorio_local = "../csv-monitoring"
caminho_local = f"{diretorio_local}/{nome_arquivo}"
 
if not os.path.exists(diretorio_local):
    os.makedirs(diretorio_local)
 
dados.to_csv(caminho_local, sep=";", index=False, header=True)
print(f"salvo local: {caminho_local}")
 
try:
    print(f"uploadno caminho:{caminho_s3}")
 
    s3_client = boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        aws_session_token=os.getenv("AWS_SESSION_TOKEN"),
        region_name=os.getenv("AWS_DEFAULT_REGION")
    )
 
    s3_client.upload_file(
        Filename=caminho_local,
        Bucket=NOME_BUCKET,
        Key=caminho_s3,
    )
 
    print(
        f"enviado para: s3://{NOME_BUCKET}/{caminho_s3}"
    )
 
except Exception as e:
    print(f"erro ao enviar arquivo: {e}")
 