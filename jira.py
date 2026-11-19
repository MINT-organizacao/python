
import requests
import os
import json
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

url = os.getenv("JIRA_URL")
email = os.getenv("JIRA_EMAIL")
token = os.getenv("JIRA_TOKEN")
projeto = os.getenv("JIRA_PROJECT")


def buscar_chamados():

    resposta = requests.get(
        f"{url.rstrip('/')}/rest/api/3/search/jql",
        auth=(email, token),
        headers={"Accept": "application/json"},
        params={
            "jql": f"project = {projeto}",
            "maxResults": 100,
            "fields": "*all"
        },
        timeout=30
    )

    resposta.raise_for_status()

    return resposta.json()


def salvar_json(dados):

    pasta = os.path.join(os.path.dirname(__file__), "jira")

    os.makedirs(pasta, exist_ok=True)

    data = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")

    caminho = os.path.join(pasta, f"chamados_{data}.json")

    with open(caminho, "w", encoding="utf-8") as arquivo:
        json.dump(dados, arquivo, ensure_ascii=False, indent=4)

    print(f"JSON salvo em: {caminho}")


dados = buscar_chamados()

salvar_json(dados)
