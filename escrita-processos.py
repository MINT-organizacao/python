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
while True:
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
    print(f"mac '{mac_atual}'")
    
    id_empresa = buscar_id_empresa(mac_atual)
    hora = datetime.now().strftime('%d-%m-%y_%H-%M-%S')
    header = [
        'mac',
        'horario',
        'id_hospital',
        'pid',
        'usuario',
        'nome_processo',
        'hora_inicio_proc',
        'status',
        'memoria_usada_pct',
        'cpu_usada_pct',
        'qtd_solicitacao_leitura',
        'qtd_solicitacao_escrita',
        'qtd_solicitacao_outros',
        'bytes_leitura',
        'bytes_escrita',
        'bytes_outros'


    ] 
    
    lista_dados = []
    
    for proc in psutil.process_iter(['pid', 'username', 'name', 'create_time', 'status', 'memory_percent', 'cpu_percent', 'io_counters']):
        dados = {
            'mac': get_mac_address(),
            'horario': datetime.now(),
            'id_hospital': id_empresa,
            'pid': None,
            'usuario': None,
            'nome_processo': None,
            'hora_inicio_proc': None,
            'status': None,
            'memoria_usada_pct': None,
            'cpu_usada_pct': None,
            'qtd_solicitacao_leitura':0,
            'qtd_solicitacao_escrita':0,
            'qtd_solicitacao_outros':0,
            'bytes_leitura':0,
            'bytes_escrita':0,
            'bytes_outros':0
        }
        try:
            info = proc.info
            dados['pid'] = info['pid']
            dados['usuario'] = info['username'] or 'N/A'
            dados['nome_processo'] = info['name'] or 'N/A'
            dados['hora_inicio_proc'] = info['create_time']
            dados['status'] = info['status']
            mem = info['memory_percent']
            dados['memoria_usada_pct']= f"{mem:.2f}%" if mem is not None else "N/A"
            cpu = info['cpu_percent']
            dados['cpu_usada_pct'] = f"{cpu:.2f}%" if cpu is not None else "N/A"
            io_counters = info['io_counters']
            if io_counters:
                read_count =io_counters.read_count
                dados['qtd_solicitacao_leitura'] = read_count if read_count is not None else "0"

                write_count = io_counters.write_count
                dados['qtd_solicitacao_escrita'] = write_count if write_count is not None else "0"
                
                other_count = getattr(io_counters, 'other_count', '0')
                dados['qtd_solicitacao_outros'] = other_count

                read_bytes = io_counters.read_bytes
                dados['bytes_leitura'] = read_bytes if read_bytes is not None else "0"
                
                write_bytes = io_counters.write_bytes
                dados['bytes_escrita'] = write_bytes if write_bytes is not None else "0"
                
                other_bytes = getattr(io_counters, 'other_bytes', '0')
                dados['bytes_outros'] = other_bytes


            
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            pass

        lista_dados.append(dados)
    
    
    dados = pd.DataFrame(lista_dados, columns=header)
    
    data_atual = datetime.now()
    ano = data_atual.strftime("%Y") 
    mes = data_atual.strftime("%m")  
    dia = data_atual.strftime("%d")  
    nome = "processos-bronze"
    
    prefixo_s3 = f"{nome}/{ano}/{mes}/{dia}"
    nome_arquivo = f"{id_empresa}-{mac_atual}-{hora}.csv"
    caminho_s3 = f"{prefixo_s3}/{nome_arquivo}"
    diretorio_local = "./csv"
    caminho_local = f"{diretorio_local}/{nome_arquivo}"
    
    if not os.path.exists(diretorio_local):
        os.makedirs(diretorio_local)
    
    dados.to_csv(caminho_local, sep=";", index=False, header=True)
    print(f"salvo local: {caminho_local}")
    
    try:
        print(f"upload no caminho:{caminho_s3}")
    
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

    time.sleep(300)
