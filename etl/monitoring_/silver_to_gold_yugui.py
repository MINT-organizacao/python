import json
import os
from collections import Counter
from datetime import datetime, timedelta, timezone
from io import BytesIO

import boto3
import mysql.connector
import pandas as pd
from botocore.config import Config

import socket
import time

NOME_BUCKET = os.environ["NOME_BUCKET"]
PREFIXO_SILVER = "bucket-silver/"
CAMINHO_GOLD = "bucket-gold/dadosTelaTerminais.json"
JANELA_MINUTOS = int(os.environ.get("JANELA_MINUTOS", "10"))  # tempo entre as capturas para determinar se o terminal está on/off

# Fuso de Brasília (UTC-3, sem horário de verão). A Lambda roda em UTC.
FUSO_BR = timezone(timedelta(hours=-3))

# Criado fora do handler: reaproveitado entre invocações "quentes"
s3 = boto3.client(
    "s3",
    config=Config(connect_timeout=5, read_timeout=15, retries={"max_attempts": 2}),
)


def normalizar_mac(mac):
    return mac.replace("-", ":").upper()


def conectar_banco():
    return mysql.connector.connect(
        host=os.environ["DB_HOST"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        database=os.environ["DB_DATABASE"],
        connection_timeout=5,  # falha rápido se o SG/rede estiver errado, em vez de ficar pendurado
    )


def buscar_ids_equipamentos():
    conexao = conectar_banco()

    try:
        cursor = conexao.cursor()
        cursor.execute("select mac_address, id from equipamento")
        ids = {normalizar_mac(mac): id_equip for mac, id_equip in cursor.fetchall()}
        cursor.close()
        return ids
    finally:
        conexao.close()


def listar_subpastas(prefixo):
    """Lista só o próximo nível de 'pastas' sob o prefixo (usa Delimiter, não varre os arquivos)."""
    paginador = s3.get_paginator("list_objects_v2")
    pastas = []

    for pagina in paginador.paginate(Bucket=NOME_BUCKET, Prefix=prefixo, Delimiter="/"):
        for item in pagina.get("CommonPrefixes", []):
            pastas.append(item["Prefix"])

    return pastas


def datas_recentes():
    """Datas (AAAA/MM/DD) que podem conter arquivos dentro da janela.

    Considera Brasília e UTC, porque não sei em qual fuso o caminho é gerado,
    e cobre a virada do dia (início e fim da janela).
    """
    agora = datetime.now(timezone.utc)
    instantes = [agora - timedelta(minutes=JANELA_MINUTOS), agora]
    datas = set()

    for instante in instantes:
        datas.add(instante.astimezone(FUSO_BR).date())
        datas.add(instante.astimezone(timezone.utc).date())

    return sorted(datas)


def buscar_ultimo_arquivo_por_mac():
    # Estrutura: bucket-silver/<empresa>/<hospital>/<mac>/AAAA/MM/DD/<arquivo>.csv
    ultimos = {}
    datas = datas_recentes()
    paginador = s3.get_paginator("list_objects_v2")

    for empresa in listar_subpastas(PREFIXO_SILVER):
        for hospital in listar_subpastas(empresa):
            for pasta_mac in listar_subpastas(hospital):
                mac = normalizar_mac(pasta_mac.rstrip("/").split("/")[-1])

                for data in datas:
                    prefixo = f"{pasta_mac}{data:%Y/%m/%d}/"

                    for pagina in paginador.paginate(Bucket=NOME_BUCKET, Prefix=prefixo):
                        for objeto in pagina.get("Contents", []):
                            caminho = objeto["Key"]
                            modificado = objeto["LastModified"]

                            if not caminho.endswith(".csv"):
                                continue

                            if mac not in ultimos or modificado > ultimos[mac][1]:
                                ultimos[mac] = (caminho, modificado)

    return ultimos


def separar_recentes(ultimos):
    limite = datetime.now(timezone.utc) - timedelta(minutes=JANELA_MINUTOS)

    return {
        mac: caminho
        for mac, (caminho, modificado) in ultimos.items()
        if modificado >= limite
    }


def ultima_captura(caminho_csv):
    arquivo = s3.get_object(Bucket=NOME_BUCKET, Key=caminho_csv)
    df = pd.read_csv(BytesIO(arquivo["Body"].read()), sep=";")

    if df.empty:
        return df

    df["horario"] = pd.to_datetime(df["horario"], errors="coerce")
    df = df.dropna(subset=["horario"])

    if df.empty:
        return df

    return df[df["horario"] == df["horario"].max()]


def identificar_equipamentos_em_alerta(arquivos_recentes, ids_equipamentos):
    em_alerta = []

    for mac, caminho in arquivos_recentes.items():
        try:
            captura = ultima_captura(caminho)
        except Exception as erro:
            print(f"Erro ao ler {caminho}: {erro}")
            continue

        if captura.empty or not (captura["status"] == "Alerta").any():
            continue

        id_equipamento = ids_equipamentos.get(mac)

        if id_equipamento is None:
            print(f"Equipamento sem id no banco: {mac}")
            continue

        em_alerta.append((int(id_equipamento), int(captura["id_hospital"].iloc[0])))

    return em_alerta


def identificar_equipamentos_sem_captura(arquivos_recentes, ids_equipamentos):
    return sorted(
        int(id_equip)
        for mac, id_equip in ids_equipamentos.items()
        if mac not in arquivos_recentes
    )


def montar_json(em_alerta, sem_captura):
    contagem = Counter(id_hospital for _, id_hospital in em_alerta)

    if contagem:
        id_hospital, quantidade = sorted(
            contagem.items(), key=lambda item: (-item[1], item[0])
        )[0]
    else:
        id_hospital, quantidade = None, 0

    return {
        "gerado_em": datetime.now(FUSO_BR).strftime("%Y-%m-%d %H:%M:%S"),
        "hospital_com_mais_equipamentos_em_alerta": id_hospital,
        "qtd_equipamentos_em_alerta_no_hospital": quantidade,
        "equipamentos_em_alerta": sorted(id_equip for id_equip, _ in em_alerta),
        "equipamentos_sem_captura_recente": sem_captura,
    }


def salvar_gold(conteudo):
    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=CAMINHO_GOLD,
        Body=json.dumps(conteudo, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

def lambda_handler(event, context):
    ids_equipamentos = buscar_ids_equipamentos()
    ultimos = buscar_ultimo_arquivo_por_mac()
    arquivos_recentes = separar_recentes(ultimos)

    em_alerta = identificar_equipamentos_em_alerta(arquivos_recentes, ids_equipamentos)
    sem_captura = identificar_equipamentos_sem_captura(arquivos_recentes, ids_equipamentos)

    salvar_gold(montar_json(em_alerta, sem_captura))

    resumo = {"em_alerta": len(em_alerta), "sem_captura": len(sem_captura)}

    return resumo