
import os
import json
import time
import requests
import boto3

from zoneinfo import ZoneInfo
from pathlib import Path
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv


BASE = Path(__file__).resolve().parent.parent

load_dotenv(BASE / ".env")

NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")

print("Bucket:", NOME_BUCKET)
print("Arquivo .env encontrado:", (BASE / ".env").exists())

load_dotenv(BASE / ".env")

load_dotenv(BASE / ".env")

JIRA_URL = os.getenv("JIRA_URL", "").rstrip("/")
JIRA_EMAIL = os.getenv("JIRA_EMAIL")
JIRA_TOKEN = os.getenv("JIRA_TOKEN")
JIRA_PROJECT = os.getenv("JIRA_PROJECT", "SUP")

PASTA = BASE / "data" / "jira"
CONTROLE = PASTA / "last_sync.json"

INTERVALO = 10  

PASTA.mkdir(parents=True, exist_ok=True)

#guardo email e token na session para reutilizar em cada requisicao
sessao = requests.Session()
sessao.auth = (JIRA_EMAIL, JIRA_TOKEN)
sessao.headers.update({"Accept": "application/json"})

def consultar_api(caminho, parametros=None): #none parametros adicionais
    url = f"{JIRA_URL}{caminho}"

    resposta = sessao.get(
        url,
        params=parametros,
        timeout=30
    )

    resposta.raise_for_status() #excessao caso der erro

    return resposta.json()

def salvar_json(caminho, dados):
    with open(caminho, "w", encoding="utf-8") as arquivo: #encoding deixa salvar com caracteres especiais
        json.dump(dados, arquivo ,ensure_ascii=False,indent=4) # ensurance_ascii deixa carac especial

def ultima_consulta():
    if not CONTROLE.exists():
        return None
    with open(CONTROLE,"r", encoding="utf-8") as arquivo:
        dados = json.load(arquivo)

    return datetime.fromisoformat(dados["data"])


def buscar_chamados(ultima_data):
    jql = f"project = {JIRA_PROJECT}"

    if ultima_data is not None:
        data_segura = ultima_data - timedelta(minutes=10)
        data_local = data_segura.astimezone(ZoneInfo("America/Sao_Paulo"))
        data_formatada = data_local.strftime("%Y-%m-%d %H:%M")

        jql += f' AND updated >= "{data_formatada}"'

    parametros = {
        "jql": jql,
        "maxResults": 100,
        "fields": "summary,status,assignee,created,updated,resolutiondate"
    }


    chamados = []

    while True:
        resposta = consultar_api("/rest/api/3/search/jql", parametros)

        chamados.extend(resposta.get("issues", []))

        token = resposta.get("nextPageToken")

        if not token:
            break

        parametros["nextPageToken"] = token

    return chamados


def buscar_historico(chave):
    caminho = f"/rest/api/3/issue/{chave}/changelog"

    resposta = consultar_api(caminho, {"maxResults": 100})

    historico = resposta.get("values", [])

    return historico

def enviar_bronze(caminho, chave):

    caminho_s3 = f"bucket-bronze/jira/{chave}.json"

    s3.upload_file(
        str(caminho),
        NOME_BUCKET,
        caminho_s3
    )

    print(f"Enviado para Bronze: {caminho_s3}")



def coletar():
    agora = datetime.now(timezone.utc)

    ultima_data = ultima_consulta()
    chamados = buscar_chamados(ultima_data)

    print(f"Chamados encontrados: {len(chamados)}")

    for chamado in chamados:
        chave = chamado["key"]
        historico = buscar_historico(chave)

        dados = {
            "chamado": chamado,
            "historico": historico
        }

        caminho = PASTA / f"{chave}.json"
        salvar_json(caminho, dados)

        print(f"Chamado {chave} salvo!")

        enviar_bronze(caminho, chave)



    salvar_json(CONTROLE, {
        "data": agora.isoformat()
    })

    



def main():
    while True:
        coletar()
        print("Coleta do Jira finalizada!")
        time.sleep(INTERVALO)


if __name__ == "__main__":
    main()




    