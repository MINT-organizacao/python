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

        query = "select cm.nome from componente_monitorado cm join equip_comp ec on cm.id = ec.fk_componente join equipamento eq on ec.fk_equipamento = eq.id where lower(eq.mac_address) = %s and ec.situacao = 1 and eq.fk_empresa = %s; "
        cursor.execute(query, (mac_address.upper(), id_empresa))

        resultados = cursor.fetchall()
        if resultados:
            componentes = [linha[0] for linha in resultados]

    except mysql.connector.Error as erro:
        print(f"Erro ao conectar ou consultar o MySQL: {erro}")
        componentes = ["Erro na Busca"]
    finally:
        if 'conexao' in locals() and conexao.is_connected():
            cursor.close()
            conexao.close()
    return componentes

mac_atual = get_mac_address().replace("-", ":").upper()
print(f"mac '{mac_atual}'")
 
id_empresa = buscar_id_empresa(mac_atual)

if not isinstance(id_empresa, int):
    raise ValueError(
        f"Equipamento {mac_atual} não possui empresa cadastrada."
    )
 
componentes = buscar_componentes(mac_atual, id_empresa)

 
monitora_cpu = False
monitora_memoria = False
monitora_disco = False
monitora_rede = False
monitora_uptime = False
 
for nome_componente in componentes:
    nome = nome_componente.lower()#in é tipo contem
    if "cpu" in nome or "processador" in nome:
        monitora_cpu = True
    if "mem" in nome or "ram" in nome:
        monitora_memoria = True
    if "disco" in nome or "hd" in nome or "ssd" in nome:
        monitora_disco = True
    if "rede" in nome:
        monitora_rede = True
    if "uptime" in nome:
        monitora_uptime = True
 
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
 
boot_time = psutil.boot_time() 
 
for x in range(20):

    dados = {
        'mac': mac_atual,
        'horario': datetime.now(),
        'cpu_usada_pct': None,
        'quantidade_nucleos': None,
        'frequencia_cpu_ghz': None,
        'processos_cpu': None,
        'memoria_total_gb': None,
        'memoria_usada_pct': None,
        'memoria_disponivel_gb': None,
        'disco_total_gb': None,
        'disco_usado_gb': None,
        'disco_disponivel_gb': None,
        'disco_usado_pct': None,
        'bytes_enviados': None,
        'bytes_recebidos': None,
        'erros_entrada': None,
        'erros_saida': None,
        'pacotes_descartados': None,
        'uptime': None
    }
 
    if monitora_cpu == True:
        dados['cpu_usada_pct'] = psutil.cpu_percent(interval=3)
        dados['quantidade_nucleos'] = psutil.cpu_count()
        dados['frequencia_cpu_ghz'] = round(psutil.cpu_freq().current / 1000, 1)
        dados['processos_cpu'] = len(psutil.pids())
    else:
        time.sleep(3)  # pra ter interv de 3 seg
    if monitora_memoria == True:
        dados['memoria_total_gb'] = round(psutil.virtual_memory().total / (1024**3), 0)
        dados['memoria_usada_pct'] = psutil.virtual_memory().percent
        dados['memoria_disponivel_gb'] = round(psutil.virtual_memory().available / (1024**3), 1)
 
    if monitora_disco == True:
        dados['disco_total_gb'] = round(psutil.disk_usage("/").total / (1024**3), 0)
        dados['disco_usado_gb'] = round(psutil.disk_usage("/").used / (1024**3), 1)
        dados['disco_disponivel_gb'] = round(psutil.disk_usage("/").free / (1024**3), 1)
        dados['disco_usado_pct'] = psutil.disk_usage("/").percent
 
    if monitora_rede == True:
        rede = psutil.net_io_counters(pernic=False, nowrap=True)
        dados['bytes_enviados'] = rede.bytes_sent
        dados['bytes_recebidos'] = rede.bytes_recv
        dados['erros_entrada'] = rede.errin
        dados['erros_saida'] = rede.errout
        dados['pacotes_descartados'] = rede.dropin + rede.dropout
 
    if monitora_uptime == True:
        dados['uptime'] = time.time() - boot_time
 
    lista_dados.append(dados)
 
 
dados = pd.DataFrame(lista_dados, columns=header)
 
data_atual = datetime.now()
ano = data_atual.strftime("%Y") 
mes = data_atual.strftime("%m")  
dia = data_atual.strftime("%d")  
nome = "bucket-bronze"

mac_arquivo = mac_atual.replace(":", "-")
 
prefixo_s3 = f"{nome}/{ano}/{mes}/{dia}"
nome_arquivo = f"{id_empresa}-{mac_arquivo}-{hora}.csv"
caminho_s3 = f"{prefixo_s3}/{nome_arquivo}"
diretorio_local = "./csv"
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
 