import os
import json
import numpy as np
import pandas as pd
import boto3
import mysql.connector
from io import BytesIO
from datetime import datetime
from zoneinfo import ZoneInfo

# ============================================================
# CONFIGURAÇÕES
# ============================================================
NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")

FUSO = ZoneInfo("America/Sao_Paulo")
PREFIXO_STATE = "bucket-gold/state"


# ============================================================
# BANCO DE DADOS (MySQL em EC2)
# ============================================================
_conexao = None


def conectar_banco():
    global _conexao
    if _conexao is None or not _conexao.is_connected():
        _conexao = mysql.connector.connect(
            host=os.getenv("DB_HOST"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"),
            database=os.getenv("DB_DATABASE"),
            port=os.getenv("DB_PORT"),
        )
    return _conexao


def _executar_query(sql, params=None):
    global _conexao
    try:
        cursor = conectar_banco().cursor(dictionary=True)
        cursor.execute(sql, params or ())
        return cursor.fetchall()
    except mysql.connector.Error as e:
        print(f"Erro MySQL ({e}); reconectando")
        _conexao = None
        cursor = conectar_banco().cursor(dictionary=True)
        cursor.execute(sql, params or ())
        return cursor.fetchall()


def listar_todos_terminais():
    rows = _executar_query(
        "SELECT fk_empresa, fk_hospital, mac_address AS mac FROM equipamento"
    )
    return [(r["fk_empresa"], r["fk_hospital"], r["mac"]) for r in rows]


# ============================================================
# STATE NO S3
# ============================================================
def _key_state(empresa, hospital, mac, data_str, tipo):
    data_iso = data_str.replace("/", "-")
    return (
        f"{PREFIXO_STATE}/empresa_{empresa}/hospital_{hospital}/"
        f"{mac.replace(':', '-')}/{data_iso}/{tipo}.json"
    )


def carregar_state(empresa, hospital, mac, data_str, tipo):
    key = _key_state(empresa, hospital, mac, data_str, tipo)
    try:
        resp = s3.get_object(Bucket=NOME_BUCKET, Key=key)
        dados = json.loads(resp["Body"].read())
        return {
            "processados": set(dados.get("processados", [])),
            "agregado": dados.get("agregado", []),
        }
    except s3.exceptions.NoSuchKey:
        return {"processados": set(), "agregado": []}
    except Exception as e:
        print(f"[state] Erro ao ler {key}: {e}")
        return {"processados": set(), "agregado": []}


def salvar_state(empresa, hospital, mac, data_str, tipo, processados, agregado):
    key = _key_state(empresa, hospital, mac, data_str, tipo)
    payload = {
        "processados": sorted(processados),
        "agregado": agregado,
        "atualizadoEm": datetime.now(FUSO).isoformat(timespec="seconds"),
    }
    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


def filtrar_novas(keys, processados):
    return [k for k in keys if k not in processados]


# ============================================================
# LEITURA S3
# ============================================================
def listar_processos_bronze(mac, data_str):
    prefixo = f"bucket-bronze/processos/{data_str}/"
    paginador = s3.get_paginator("list_objects_v2")
    arquivos = []
    for pagina in paginador.paginate(Bucket=NOME_BUCKET, Prefix=prefixo):
        for obj in pagina.get("Contents", []):
            if obj["Key"].endswith(".csv") and mac.replace(":", "-") in obj["Key"]:
                arquivos.append(obj["Key"])
    return arquivos


# ============================================================
# LIMPEZA / OBTENÇÃO DO DATAFRAME
# ============================================================
def _limpar_processos(df):
    df = df.copy()
    df["memoria_usada_pct"] = df["memoria_usada_pct"].astype(str).str.replace("%", "").astype(float)
    df["cpu_usada_pct"] = df["cpu_usada_pct"].astype(str).str.replace("%", "").astype(float)
    df["horario"] = pd.to_datetime(df["horario"], errors="coerce")
    return df.dropna(subset=["horario", "memoria_usada_pct", "cpu_usada_pct"])


def _obter_df_processos(empresa, hospital, mac, data_str):
    stats = {"arquivos_totais": 0, "arquivos_novos": 0}

    keys_todas = listar_processos_bronze(mac, data_str)
    stats["arquivos_totais"] = len(keys_todas)
    if not keys_todas:
        return pd.DataFrame(), stats

    state = carregar_state(empresa, hospital, mac, data_str, "processos")
    keys_novas = filtrar_novas(keys_todas, state["processados"])
    stats["arquivos_novos"] = len(keys_novas)

    df_cache = pd.DataFrame(state["agregado"])
    if not df_cache.empty:
        df_cache["horario"] = pd.to_datetime(df_cache["horario"])

    if keys_novas:
        print(f"[{mac}] {len(keys_novas)} CSVs novos de {len(keys_todas)} (processos)")
        dfs = []
        for key in keys_novas:
            resp = s3.get_object(Bucket=NOME_BUCKET, Key=key)
            dfs.append(pd.read_csv(BytesIO(resp["Body"].read()), sep=";"))
        df_novo = _limpar_processos(pd.concat(dfs, ignore_index=True))
        df_cache = pd.concat([df_cache, df_novo], ignore_index=True)
        df_cache = (
            df_cache.drop_duplicates(subset=["horario", "nome_processo"], keep="last")
            .sort_values("horario")
            .reset_index(drop=True)
        )
        state["processados"] |= set(keys_novas)
    else:
        print(f"[{mac}] Nenhum CSV de processos novo")

    if df_cache.empty:
        return df_cache, stats

    colunas_state = ["horario", "nome_processo", "memoria_usada_pct", "cpu_usada_pct", "status"]
    colunas_state = [c for c in colunas_state if c in df_cache.columns]

    agregado_serial = []
    for _, row in df_cache[colunas_state].iterrows():
        item = {"horario": row["horario"].strftime("%Y-%m-%dT%H:%M:%S")}
        for c in colunas_state:
            if c == "horario":
                continue
            v = row[c]
            item[c] = float(v) if isinstance(v, (int, float, np.floating)) else v
        agregado_serial.append(item)

    salvar_state(empresa, hospital, mac, data_str, "processos",
                 state["processados"], agregado_serial)

    return df_cache, stats


# ============================================================
# GOLD: GRÁFICO + ALERTAS
# ============================================================
def processar_gold_processos_e_alertas(empresa, hospital, mac, data_str):
    df, stats = _obter_df_processos(empresa, hospital, mac, data_str)
    if df.empty:
        print(f"[{mac}] Sem dados de processos para {data_str}")
        return stats

    # ---- gráfico ----
    df = df.copy()
    df["minuto"] = df["horario"].dt.floor("min").dt.strftime("%H:%M")
    pivot = df.pivot_table(
        index="minuto", columns="nome_processo",
        values="memoria_usada_pct", aggfunc="mean",
    ).fillna(0)

    medias_processos = pivot.mean()
    processos_relevantes = medias_processos[medias_processos >= 5].index.tolist()

    series = {}
    for proc in processos_relevantes:
        series[proc] = pivot[proc].round(2).tolist()

    outros_cols = [c for c in pivot.columns if c not in processos_relevantes]
    if outros_cols:
        series["Outros"] = pivot[outros_cols].sum(axis=1).round(2).tolist()

    payload = {
        "terminal": mac,
        "recurso": "memoria_usada_pct",
        "data": data_str,
        "labels": pivot.index.tolist(),
        "series": series,
    }
    key_gold = (
        f"bucket-gold/gestor/empresa_{empresa}/hospital_{hospital}/"
        f"{mac.replace(':', '-')}/{data_str}/processos.json"
    )
    s3.put_object(
        Bucket=NOME_BUCKET, Key=key_gold,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Salvo Gold (Gráfico): {key_gold}")

    # ---- alertas ----
    condicao_anormal = (
        (df["status"].isin(["zombie", "stopped"])) |
        (df["cpu_usada_pct"] >= 90) |
        (df["memoria_usada_pct"] >= 90)
    )
    df_alertas = df[condicao_anormal].copy()

    key_alerta = (
        f"bucket-gold/gestor/empresa_{empresa}/hospital_{hospital}/"
        f"{mac.replace(':', '-')}/{data_str}/processos_alertas.json"
    )

    if df_alertas.empty:
        payload = {"terminal": mac, "data": data_str, "alertas": []}
        s3.put_object(
            Bucket=NOME_BUCKET, Key=key_alerta,
            Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
        print(f"Salvo Gold (Alertas Vazios): {key_alerta}")
        return stats

    df_alertas = df_alertas.sort_values(by=["nome_processo", "horario"])
    alertas_finais = []
    processo_atual = None
    ultimo_horario = None
    inicio_alerta = None
    motivo_anterior = ""

    for _, row in df_alertas.iterrows():
        proc = row["nome_processo"]
        horario = row["horario"]

        motivo = ""
        if row["status"] in ["zombie", "stopped"]:
            motivo = f"Processo travado (status: {row['status']})"
        elif row["cpu_usada_pct"] >= 90:
            motivo = f"Uso crítico de CPU ({row['cpu_usada_pct']:.1f}%)"
        elif row["memoria_usada_pct"] >= 90:
            motivo = f"Uso crítico de Memória ({row['memoria_usada_pct']:.1f}%)"

        if proc != processo_atual or (horario - ultimo_horario).total_seconds() > 300:
            if processo_atual is not None:
                alertas_finais.append({
                    "processo": processo_atual,
                    "motivo": motivo_anterior,
                    "horario_inicio": inicio_alerta.strftime("%H:%M"),
                    "horario_fim": ultimo_horario.strftime("%H:%M"),
                })
            processo_atual = proc
            inicio_alerta = horario
            motivo_anterior = motivo

        ultimo_horario = horario

    if processo_atual is not None:
        alertas_finais.append({
            "processo": processo_atual,
            "motivo": motivo_anterior,
            "horario_inicio": inicio_alerta.strftime("%H:%M"),
            "horario_fim": ultimo_horario.strftime("%H:%M"),
        })

    alertas_finais = alertas_finais[-10:]
    payload = {"terminal": mac, "data": data_str, "alertas": alertas_finais}
    s3.put_object(
        Bucket=NOME_BUCKET, Key=key_alerta,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Salvo Gold (Alertas): {key_alerta}")
    return stats


# ============================================================
# HANDLER — PROCESSOS / ALERTAS
# ============================================================
def lambda_handler(event, context):
    # data_str = datetime.now(FUSO).strftime("%Y/%m/%d")   # dinâmica (produção)
    data_str = event.get("data") or "2026/12/04"            # fixa para teste

    terminais = listar_todos_terminais()
    print(f"[processos] {len(terminais)} terminais, data={data_str}")

    resumo = {
        "terminais": 0, "arquivos_totais": 0, "arquivos_novos": 0, "erros": [],
    }

    for empresa, hospital, mac in terminais:
        try:
            st = processar_gold_processos_e_alertas(empresa, hospital, mac, data_str)
            resumo["terminais"] += 1
            resumo["arquivos_totais"] += st["arquivos_totais"]
            resumo["arquivos_novos"] += st["arquivos_novos"]
        except Exception as e:
            print(f"[{mac}] ERRO processos: {e}")
            resumo["erros"].append({"mac": mac, "erro": str(e)})

    print(f"[processos] Resumo: {resumo}")
    if resumo["erros"]:
        raise RuntimeError(f"{len(resumo['erros'])} terminais falharam")
    return {"statusCode": 200, "body": resumo}