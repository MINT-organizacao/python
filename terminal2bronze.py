import json, sys, time, random
from datetime import datetime
import boto3, psutil

BUCKET = "nome_do_bucket"

session = boto3.Session(
    aws_access_key_id="aws_access_key_id",
    aws_secret_access_key="aws_secret_access_key",
    aws_session_token="aws_session_token",
    region_name="us-east-1",
)
s3_client = session.client("s3")

# Exemplo de função que realiza a captura de dados dos componentes da máquina local. Adaptar com os dados reais a serem capturados

# def exemplo_captura_terminal():
#     return {
#         "cpu_usage": psutil.cpu_percent(),
#         "ram_usage": psutil.virtual_memory().percent
#     }

# Chama a função de captura, armazena o resultado em uma variável, nomeia o objeto json e 
# sobe ele para o prefixo bronze do bucket. Função num loop eterno, realiza uma captura por minuto

# def main():
#     while True:
#         agora = datetime.now()
#         captura = exemplo_captura_terminal()
#         captura["timestamp"] = agora.isoformat(timespec="seconds")
#         nome_objeto_s3 = f"{agora:%Y-%m-%d_%H-%M}_{id}.json"
#         s3_client.put_object(
#             Bucket=BUCKET,
#             Key=f"bronze/{nome}",
#             Body=json.dumps(captura).encode(),
#         )
#         time.sleep(60)


# Executa apenas a função main() ao iniciar o script python

# if __name__ == "__main__":
#     main()