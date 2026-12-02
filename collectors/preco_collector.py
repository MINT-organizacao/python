# =============================================================================
# COLETOR DE PREÇOS - VISÃO FINANCEIRA (RICARDO FONTES)
# -----------------------------------------------------------------------------
# Uma vez por dia busca o menor preço de cada peça do catalogo_componente no
# Google Shopping (via SerpApi) e grava preço, loja, link e data no MySQL.
# O silver_to_gold_finan.py só lê essa tabela: nunca chama a API.
# Peças iguais (ex.: HDD 2 TB no Essencial e no Plus) são buscadas uma vez só,
# então são 7 buscas por dia (~210 por mês; o plano grátis tem 250).
# =============================================================================

import os
import time
import requests
import mysql.connector

from pathlib import Path
from dotenv import load_dotenv

BASE = Path(__file__).resolve().parent.parent

load_dotenv(BASE / ".env")

SERPAPI_KEY = os.getenv("SERPAPI_KEY")
URL_SERPAPI = "https://serpapi.com/search.json"

INTERVALO = 86400  # 1 dia


def conectar_banco():
    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE")
    )

    return conexao


def escolher_menor(resultados, preco_minimo):
    # fica com o menor preço acima do piso (abaixo dele costuma ser cabo, adaptador ou peça usada)
    validos = [r for r in resultados if r.get("extracted_price") is not None and r["extracted_price"] >= preco_minimo]

    if not validos:
        return None

    menor = min(validos, key=lambda r: r["extracted_price"])

    return {"preco": menor["extracted_price"], "loja": menor.get("source"), "link": menor.get("product_link")}


def buscar_menor_preco(termo, preco_minimo):
    resposta = requests.get(
        URL_SERPAPI,
        params={
            "engine": "google_shopping",
            "q": termo,
            "gl": "br",
            "hl": "pt-br",
            "api_key": SERPAPI_KEY
        },
        timeout=30
    )

    resposta.raise_for_status()  # excecao caso der erro

    return escolher_menor(resposta.json().get("shopping_results", []), preco_minimo)


def atualizar_catalogo():
    conexao = conectar_banco()

    try:
        cursor = conexao.cursor()
        cursor.execute("select termo_busca, max(preco_minimo_aceito) from catalogo_componente group by termo_busca")
        termos = cursor.fetchall()

        for termo, preco_minimo in termos:
            try:
                achado = buscar_menor_preco(termo, float(preco_minimo))
            except Exception as erro:
                # não imprime o erro inteiro: o do requests traz a URL com a api_key
                status = getattr(getattr(erro, "response", None), "status_code", None)
                print(f"Erro ao buscar '{termo}', mantendo o preço anterior: {type(erro).__name__} {status or ''}")
                continue

            if achado is None:
                print(f"Nenhum preço válido para '{termo}', mantendo o preço anterior")
                continue

            cursor.execute(
                "update catalogo_componente set preco = %s, loja = %s, link = %s, consultado_em = now() where termo_busca = %s",
                (achado["preco"], achado["loja"], achado["link"], termo)
            )
            conexao.commit()

            print(f"{termo}: R$ {achado['preco']} ({achado['loja']})")

        cursor.close()

    finally:
        conexao.close()


def iniciar_coleta():
    while True:  # roda uma vez por dia
        try:
            print("Atualizando preços do catálogo...")
            atualizar_catalogo()
            print("Preços atualizados!")
            time.sleep(INTERVALO)

        except KeyboardInterrupt:  # ctrl + c encerra
            print("Coleta de preços encerrada")
            break

        except Exception as erro:
            print(f"erro na coleta de preços: {erro}")
            time.sleep(INTERVALO)


if __name__ == "__main__":
    iniciar_coleta()
