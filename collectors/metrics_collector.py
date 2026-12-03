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
INTERVALO_BANCO = 300
INTERVALO_CSV = 60  

def buscar_id_empresa(mac_address):
     id_empresa = 1
     try:
         conexao = mysql.connector.connect(
             host=os.getenv("DB_HOST"),
             user=os.getenv("DB_USER"),
             password=os.getenv("DB_PASSWORD"),
             database=os.getenv("DB_DATABASE"),
             port=os.getenv("DB_PORT")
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
# def buscar_id_empresa(mac_address):
#     id_empresa = 1

#     try:
#         conexao = mysql.connector.connect(
#             host=os.getenv("DB_HOST"),
#             user=os.getenv("DB_USER"),
#             password=os.getenv("DB_PASSWORD"),
#             database=os.getenv("DB_DATABASE"),
#             port=os.getenv("DB_PORT")
#         )

#         cursor = conexao.cursor()

#         query = "SELECT fk_empresa FROM equipamento WHERE LOWER(mac_address) = %s LIMIT 1"

#         cursor.execute(query, (mac_address.lower(),))

#         resultado = cursor.fetchone()

#         if resultado:
#             id_empresa = resultado[0]  

#     except mysql.connector.Error as erro:
#         # MUDANÇA AQUI: imprimir o erro real
#         print(f"Erro no MySQL: {erro}") 
#         id_empresa = "Erro na Busca"

#     finally:
#         if 'conexao' in locals() and conexao.is_connected():
#             cursor.close()
#             conexao.close()

#     return id_empresa

def buscar_componentes(mac_address, id_empresa):
    componentes = [] 

    try:
        conexao = mysql.connector.connect(
            host=os.getenv("DB_HOST"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"),
            database=os.getenv("DB_DATABASE"),
            port=os.getenv("DB_PORT")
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
 

def capturar(comando):
    return eval(comando)()
lista_dados = []


def coletar_dados(componentes):
    lista_dados = []

    for x in range(5):
        time.sleep(2)

        dados = {
            "mac": mac_atual,
            "horario": datetime.now()
        }

        for identificador, comando in componentes:
            try:
                dados[identificador] = capturar(comando)
            except Exception as erro:
                print(f"Erro ao coletar {identificador}: {erro}")
                dados[identificador] = None

        lista_dados.append(dados)

    return pd.DataFrame(lista_dados)
 
def salvar_dados(dados, id_empresa):
    data_atual = datetime.now()

    ano = data_atual.strftime("%Y")
    mes = data_atual.strftime("%m")
    dia = data_atual.strftime("%d")

    nome = "bucket-bronze"
    prefixo_s3 = f"{nome}/{ano}/{mes}/{dia}"

    hora = data_atual.strftime("%d-%m-%y_%H-%M-%S-%f")
    nome_arquivo = f"{id_empresa}-{mac_atual}-{hora}.csv"

    caminho_s3 = f"{prefixo_s3}/{nome_arquivo}"

    diretorio_local = "../csv-monitoring"
    caminho_local = f"{diretorio_local}/{nome_arquivo}"

    os.makedirs(diretorio_local, exist_ok=True)

    dados.to_csv(
        caminho_local,
        sep=";",
        index=False,
        header=True
    )

    print(f"Salvo localmente: {caminho_local}")

    try:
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
            Key=caminho_s3
        )

        print(f"Enviado para: s3://{NOME_BUCKET}/{caminho_s3}")

    except Exception as erro:
        print(f"Erro ao enviar arquivo: {erro}")


def iniciar_monitoramento():
    id_empresa = None
    componentes = []

    ultima_consulta = 0
    ultima_coleta = 0

    while True:
        try:
            agora = time.monotonic()

            # Consulta o MySQL a cada 5 minutos
            if agora - ultima_consulta >= INTERVALO_BANCO:

                novo_id = buscar_id_empresa(mac_atual)

                if isinstance(novo_id, int):
                    novos_componentes = buscar_componentes(
                        mac_atual, novo_id
                    )

                    id_empresa = novo_id
                    componentes = novos_componentes

                    print(f"Componentes atualizados: {len(componentes)}")
                else:
                    print("Equipamento não encontrado no banco")
                    id_empresa = None
                    componentes = []

                ultima_consulta = time.monotonic()

            # Gera o CSV a cada 1 minuto
            agora = time.monotonic()

            if agora - ultima_coleta >= INTERVALO_CSV:

                if id_empresa is not None and componentes:
                    dados = coletar_dados(componentes)
                    salvar_dados(dados, id_empresa)

                    print("CSV gerado e processamento concluído")

                else:
                    print("Nenhum componente ativo para coletar")

                ultima_coleta = time.monotonic()

            time.sleep(1)

        except KeyboardInterrupt:
            print("Monitoramento encerrado")
            break

        except Exception as erro:
            print(f"Erro: {erro}")
            time.sleep(5)


if __name__ == "__main__":
    iniciar_monitoramento()
 