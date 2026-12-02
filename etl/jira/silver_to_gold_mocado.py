import pandas as pd
import random
import boto3
import os
import mysql.connector

from pathlib import Path
from dotenv import load_dotenv
from io import StringIO

BASE = Path(__file__).resolve().parents[2]
load_dotenv(BASE / ".env")

NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")

SILVER_DEMO = "bucket-silver/jira/dados_simulados.csv"

ID_EMPRESA = 1

def buscar_hospitais():

    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database="db_mint"
    )

    cursor = conexao.cursor(dictionary=True)

    cursor.execute("""
        SELECT DISTINCT hospital.id, hospital.nome
        FROM hospital
        JOIN equipamento
            ON equipamento.fk_hospital = hospital.id
        WHERE equipamento.fk_empresa = %s
    """, (ID_EMPRESA,))

    hospitais = cursor.fetchall()

    for hospital in hospitais:

        cursor.execute("""
            SELECT mac_address
            FROM equipamento
            WHERE fk_hospital = %s
            AND fk_empresa = %s
        """, (hospital["id"], ID_EMPRESA))

        equipamentos = cursor.fetchall()

        hospital["equipamentos"] = []

        for equipamento in equipamentos:
            hospital["equipamentos"].append(
                equipamento["mac_address"]
            )

    cursor.close()
    conexao.close()

    return hospitais

def gerar_dados():

    hospitais = buscar_hospitais()

    if not hospitais:
        raise ValueError("Nenhum hospital encontrado para essa empresa.")

    slas = [
        "SLA 1",
        "SLA 2",
        "SLA 3",
        "SLA 4"
    ]

    mes_atual = pd.Timestamp.now(
        tz="America/Sao_Paulo"
    ).strftime("%Y-%m")

    meses = pd.period_range(
    start="2026-01",
    end=mes_atual,
    freq="M"
)

    dados = []

    ## cenario financeiro moderado
    cenario = "Moderado"
    custo_alvo = random.randint(25001, 50000)
    fator = random.uniform(0.6, 1.0)

        # criticidade de cada hospital
    random.shuffle(slas)

    indice = 0

    for hospital in hospitais:
        hospital["fator"] = random.uniform(0.5, 1.5)
        hospital["sla_critica"] = slas[indice]

        indice += 1

        if indice == 4:
            indice = 0

    for mes in meses:

        fator_mes = random.uniform(0.3, 2.5)

        for hospital in hospitais:

            fator_hospital = hospital["fator"]

            for sla in slas:

                if sla == hospital["sla_critica"]:
                    fator_sla = 5
                else:
                    fator_sla = 0.5

                cumpridas = random.randint(15, 40)

                quebradas = max(1, int(
                    random.randint(1, 4)
                    * fator
                    * fator_mes
                    * fator_sla
                ))

                em_andamento = random.randint(0, 2)

                # slas cumpridas
                for i in range(cumpridas):

                    dados.append({
                        "id_empresa": ID_EMPRESA,
                        "id_hospital": hospital["id"],
                        "hospital": hospital["nome"],
                        "mac": random.choice(hospital["equipamentos"]),
                        "mes": str(mes),
                        "sla": sla,
                        "situacao_sla": "Cumprida",
                        "sla_quebrada": False,
                        "prejuizo": 0,
                        "origem": "Simulado"
                    })

                # slas quebradas
                for i in range(quebradas):

                    if sla == "SLA 1":
                        prejuizo = random.randint(50, 250)

                    elif sla == "SLA 2":
                        prejuizo = random.randint(80, 400)

                    elif sla == "SLA 3":
                        prejuizo = random.randint(100, 500)

                    else:
                        prejuizo = random.randint(150, 700)

                    prejuizo = round(
                        prejuizo * fator_hospital, 2
                    )

                    dados.append({
                        "id_empresa": ID_EMPRESA,
                        "id_hospital": hospital["id"],
                        "hospital": hospital["nome"],
                        "mac": random.choice(hospital["equipamentos"]),
                        "mes": str(mes),
                        "sla": sla,
                        "situacao_sla": "Quebrada",
                        "sla_quebrada": True,
                        "prejuizo": prejuizo,
                        "origem": "Simulado"
                    })

                # slas em andamento no mes atual
                if str(mes) == mes_atual:

                    for i in range(em_andamento):

                        dados.append({
                            "id_empresa": ID_EMPRESA,
                            "id_hospital": hospital["id"],
                            "hospital": hospital["nome"],
                            "mac": random.choice(hospital["equipamentos"]),
                            "mes": str(mes),
                            "sla": sla,
                            "situacao_sla": "Em andamento",
                            "sla_quebrada": False,
                            "prejuizo": 0,
                            "origem": "Simulado"
                        })

    df = pd.DataFrame(dados)

    # ajusta os custos ao cenario sorteado
    custo_total = df["prejuizo"].sum()

    fator_ajuste = custo_alvo / custo_total

    df["prejuizo"] = (
        df["prejuizo"] * fator_ajuste
    ).round(2)

    # corrige diferenca de centavos
    diferenca = round(
        custo_alvo - df["prejuizo"].sum(), 2
    )

    indice = df["prejuizo"].idxmax()

    df.loc[indice, "prejuizo"] = round(
        df.loc[indice, "prejuizo"] + diferenca, 2
    )

    return df


def transformar():

    df = gerar_dados()

    # transforma o dataframe em csv
    csv_buffer = StringIO()

    df.to_csv(
        csv_buffer,
        index=False,
        sep=";"
    )

    # envia os dados simulados para silver
    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=SILVER_DEMO,
        Body=csv_buffer.getvalue().encode("utf-8"),
        ContentType="text/csv"
    )

    print("Dados simulados enviados!")
    print("Total de registros:", len(df))
    print("Custo simulado:", df["prejuizo"].sum())
    print("Caminho:", SILVER_DEMO)


if __name__ == "__main__":
    transformar()