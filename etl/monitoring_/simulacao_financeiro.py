# =============================================================================
# SIMULAÇÃO DA SILVER - VISÃO FINANCEIRA (RICARDO FONTES)
# -----------------------------------------------------------------------------
# Gera 90 dias de dados para 6 terminais (3 no Santa Marcelina, 3 no São Donato)
# com a MESMA estrutura dos CSVs da Silver de monitoramento.
# Os arquivos vão para um prefixo separado (SILVER_PREFIX_FINAN no .env), então
# não mistura com a Silver real. Não altera o coletor nem o bronze_to_silver.
# Rodar DEPOIS do script-financeiro.sql (que cadastra os 6 MACs abaixo).
# =============================================================================

import os
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import boto3
import mysql.connector
from dotenv import load_dotenv

BASE = Path(__file__).resolve().parents[2]
load_dotenv(BASE / ".env")

NOME_BUCKET = os.getenv("NOME_BUCKET")
PREFIXO = os.getenv("SILVER_PREFIX_FINAN", "bucket-silver-simulacao/")

DIAS = 90

# limites iguais aos do banco (equip_comp); totais com limite alto para nunca virar alerta
LIMITES = {
    "cpu_usada_pct": 85.5,
    "memoria_usada_pct": 85.0,
    "disco_usado_pct": 90.0,
    "quantidade_nucleos": 999999,
    "memoria_total_gb": 999999,
    "disco_total_gb": 999999,
}

# Cada terminal: uso de cada componente no 1º e no último dia (o pico diário sobe em linha reta)
# e o hardware instalado. Os números reproduzem o mock dashboard-ricardo-v4.
TERMINAIS = [
    # Santa Marcelina: sobra de RAM
    {"mac": "02:00:00:00:00:01", "threads": 24, "ram_gb": 32, "disco_gb": 2560,
     "cpu": (38, 38), "ram": (30, 30), "disco": (39, 41)},
    {"mac": "02:00:00:00:00:02", "threads": 24, "ram_gb": 32, "disco_gb": 2560,
     "cpu": (42, 42), "ram": (33, 33), "disco": (50, 60)},
    {"mac": "02:00:00:00:00:03", "threads": 20, "ram_gb": 32, "disco_gb": 2560,
     "cpu": (68, 68), "ram": (58, 58), "disco": (62, 74)},
    # São Donato: RAM chegando no limite
    {"mac": "02:00:00:00:00:04", "threads": 24, "ram_gb": 32, "disco_gb": 2560,
     "cpu": (72, 72), "ram": (62, 62), "disco": (68, 80)},
    {"mac": "02:00:00:00:00:05", "threads": 20, "ram_gb": 16, "disco_gb": 2560,
     "cpu": (66, 66), "ram": (60, 79), "disco": (55, 55)},
    {"mac": "02:00:00:00:00:06", "threads": 20, "ram_gb": 16, "disco_gb": 2560,
     "cpu": (74, 74), "ram": (78, 90), "disco": (63, 63)},
]

# formato do uso ao longo do dia: mais alto no horário de exames (8h às 18h)
FORMATO_DIA = np.array([0.55] * 7 + [0.8] + [1.0] * 11 + [0.8] + [0.6] * 4)

s3 = boto3.client("s3")


def conectar_banco():
    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE")
    )

    return conexao


def buscar_equipamentos():
    conexao = conectar_banco()

    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute("select mac_address as mac, fk_empresa as id_empresa, fk_hospital as id_hospital from equipamento")
        equipamentos = cursor.fetchall()
        cursor.close()

        return pd.DataFrame(equipamentos, columns=["mac", "id_empresa", "id_hospital"])

    finally:
        conexao.close()


def caminho_simulacao(prefixo, id_empresa, id_hospital, mac, dia):
    mac = mac.replace(":", "-")  # mesmo tratamento do bronze_to_silver
    return f"{prefixo}empresa_{id_empresa}/hospital_{id_hospital}/{mac}/{dia:%Y}/{dia:%m}/{dia:%d}/simulacao.csv"


def gerar_dia(terminal, dia, inicio):
    # semente fixa por terminal e dia: rodar de novo gera os mesmos números
    semente = int(terminal["mac"][-2:]) * 1000 + (dia - inicio).days
    aleatorio = np.random.default_rng(semente)

    progresso = (dia - inicio).days / (DIAS - 1)  # 0 no primeiro dia, 1 no último
    linhas = []

    for hora in range(24):
        horario = datetime(dia.year, dia.month, dia.day, hora)

        valores = {}
        for chave, componente in [("cpu", "cpu_usada_pct"), ("ram", "memoria_usada_pct"), ("disco", "disco_usado_pct")]:
            primeiro, ultimo = terminal[chave]
            pico_do_dia = primeiro + (ultimo - primeiro) * progresso

            if componente == "disco_usado_pct":
                valor = pico_do_dia - 1 + aleatorio.uniform(0, 1)  # disco quase não varia no dia
            else:
                valor = pico_do_dia * FORMATO_DIA[hora] + aleatorio.uniform(-1, 1)

            valores[componente] = round(min(max(valor, 0), 100), 2)

        valores["quantidade_nucleos"] = terminal["threads"]
        valores["memoria_total_gb"] = terminal["ram_gb"]
        valores["disco_total_gb"] = terminal["disco_gb"]

        for componente, valor in valores.items():
            limite = LIMITES[componente]
            linhas.append({
                "id_empresa": terminal["id_empresa"],
                "id_hospital": terminal["id_hospital"],
                "mac": terminal["mac"],
                "horario": horario,
                "componente": componente,
                "valor": valor,
                "limite_min": 0,
                "limite_max": limite,
                "status": "Alerta" if valor > limite else "Normal"
            })

    return pd.DataFrame(linhas)


def main():
    equipamentos = buscar_equipamentos()
    # 90 dias terminando hoje: a mesma janela que o silver_to_gold_finan lê
    inicio = date.today() - timedelta(days=DIAS - 1)

    for terminal in TERMINAIS:
        cadastro = equipamentos[equipamentos["mac"].str.upper() == terminal["mac"]]

        if cadastro.empty:
            print("MAC não cadastrado, rode o script-financeiro.sql:", terminal["mac"])
            continue

        terminal = dict(
            terminal,
            id_empresa=int(cadastro["id_empresa"].iloc[0]),
            id_hospital=int(cadastro["id_hospital"].iloc[0])
        )

        for i in range(DIAS):
            dia = inicio + timedelta(days=i)
            dados = gerar_dia(terminal, dia, inicio)
            caminho = caminho_simulacao(PREFIXO, terminal["id_empresa"], terminal["id_hospital"], terminal["mac"], dia)

            s3.put_object(
                Bucket=NOME_BUCKET,
                Key=caminho,
                Body=dados.to_csv(index=False, sep=";").encode("utf-8")
            )

        print(f"Terminal {terminal['mac']}: {DIAS} dias salvos em {PREFIXO}")

    print("Simulação finalizada!")


if __name__ == "__main__":
    main()
