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

    return id_empresa

mac_atual = get_mac_address()

id_empresa = buscar_id_empresa(mac_atual)

hora = datetime.now().strftime('%d-%m-%y_%H-%M-%S')

header = [
    'mac',
    'horario',
    'cpu_usada_pct', 
    'quantidade_nucleos', 
    'frequencia_cpu_ghz', 
    'processos_cpu', 
    'memoria_total_gb', 
    'memoria_usada_pct', 
    'memoria_disponivel_gb', 
    'disco_total_gb', 
    'disco_usado_gb', 
    'disco_disponivel_gb', 
    'disco_usado_pct', 
    'bytes_enviados', 
    'bytes_recebidos', 
    'erros_entrada', 
    'erros_saida', 
    'pacotes_descartados',
    'uptime'
]


lista_dados = []

# UPTIME (Cálculo do tempo de atividade)
boot_time = psutil.boot_time() 

for x in range(20):

    uptime_seconds = time.time() - boot_time 
    # uptime_formatado = str(timedelta(seconds=int(uptime_seconds))) 

    dados = {
        'mac': get_mac_address(),
        'horario': datetime.now(),
        'cpu_usada_pct': psutil.cpu_percent(interval=3),
        'quantidade_nucleos': psutil.cpu_count(),
        'frequencia_cpu_ghz': round(psutil.cpu_freq().current / 1000, 1),
        'processos_cpu': len(psutil.pids()),

        'memoria_total_gb': round(psutil.virtual_memory().total / (1024**3), 0),
        'memoria_usada_pct': psutil.virtual_memory().percent,
        'memoria_disponivel_gb': round(psutil.virtual_memory().available / (1024**3), 1),


        'disco_total_gb': round(psutil.disk_usage("/").total / (1024**3), 0),
        'disco_usado_gb': round(psutil.disk_usage("/").used / (1024**3), 1),
        'disco_disponivel_gb': round(psutil.disk_usage("/").free / (1024**3), 1),
        'disco_usado_pct': psutil.disk_usage("/").percent,

        'bytes_enviados': psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).bytes_sent,
        'bytes_recebidos': psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).bytes_recv,
        'erros_entrada': psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).errin,
        'erros_saida': psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).errout,
        'pacotes_descartados': psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).dropin + psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).dropout,

        'uptime': uptime_seconds
    }

    lista_dados.append(dados)


dados = pd.DataFrame(lista_dados, columns=header)

# if os.path.exists(f'./csv/{id_empresa}-{mac_atual}-{hora}.csv'):

#     dados.to_csv(
#         f'./csv/{id_empresa}-{mac_atual}-{hora}.csv',
#         mode='a',
#         sep=';',
#         index=False,
#         header=False
#     )

# else:

#     dados.to_csv(
#         f'./csv/{id_empresa}-{mac_atual}-{hora}.csv',
#         mode='w',
#         sep=';',
#         index=False,
#         header=True
#     )

data_atual = datetime.now()
ano = data_atual.strftime("%Y") 
mes = data_atual.strftime("%m")  
dia = data_atual.strftime("%d")  
nome = "bucket-bronze"

prefixo_s3 = f"{nome}/{ano}/{mes}/{dia}"
nome_arquivo = f"{id_empresa}-{mac_atual}-{hora}.csv"

caminho_s3 = f"{prefixo_s3}/{nome_arquivo}"

diretorio_local = "./csv"
caminho_local = f"{diretorio_local}/{nome_arquivo}"

if not os.path.exists(diretorio_local):
    os.makedirs(diretorio_local)

dados.to_csv(caminho_local, sep=";", index=False, header=True)
print(f"Arquivo salvo localmente em: {caminho_local}")

try:
    print(f"iniciando o uploadno caminho: {caminho_s3}")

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
        f"Arquivo enviado para: s3://{NOME_BUCKET}/{caminho_s3}"
    )

except Exception as e:
    print(f"Erro ao enviar arquivo para o S3: {e}")

    
