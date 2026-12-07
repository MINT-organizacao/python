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

JANELA_PROJECAO = 5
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


def buscar_componentes_visiveis():
    linhas = _executar_query("""
        SELECT identificador, nome
        FROM componente_monitorado
        WHERE tipo_valor NOT IN ('bytes', 'erros', 'pacotes')
    """)
    return [
        {
            "nome_banco": row["identificador"],
            "nome_silver": row["identificador"],
            "nome_amigavel": row["nome"],
        }
        for row in linhas
    ]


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
def listar_silver_do_dia(empresa, hospital, mac, data_str):
    prefixo = (
        f"bucket-silver/empresa_{empresa}/hospital_{hospital}/"
        f"{mac.replace(':', '-')}/{data_str}/"
    )
    paginador = s3.get_paginator("list_objects_v2")
    arquivos = []
    for pagina in paginador.paginate(Bucket=NOME_BUCKET, Prefix=prefixo):
        for obj in pagina.get("Contents", []):
            if obj["Key"].endswith(".csv"):
                arquivos.append(obj["Key"])
    return arquivos


def ler_csvs_silver(keys):
    dfs = []
    for key in keys:
        try:
            resp = s3.get_object(Bucket=NOME_BUCKET, Key=key)
            dfs.append(pd.read_csv(BytesIO(resp["Body"].read()), sep=";"))
        except Exception as e:
            print(f"Erro ao ler {key}: {e}")
    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()


# ============================================================
# AGREGAÇÃO / PROJEÇÃO
# ============================================================
def agregar_minuto_por_componente(df):
    df = df.copy()
    df["horario"] = pd.to_datetime(
        df["horario"], format="%Y-%m-%d %H:%M:%S", errors="coerce"
    )
    df = df.dropna(subset=["horario", "valor"])
    df["minuto"] = df["horario"].dt.floor("min")
    return (
        df.groupby(["componente", "minuto"])["valor"]
        .mean().round(2).reset_index()
    )


def calcular_projecao(timestamps_minutos, uso_real_minutos, janela_horas):
    pares = [
        (ts, v) for ts, v in zip(timestamps_minutos, uso_real_minutos)
        if v is not None
        and not (isinstance(v, float) and (np.isnan(v) or np.isinf(v)))
    ]

    if len(pares) < 2:
        ultimo = float(pares[-1][1]) if pares else 0.0
        ultimo_ts = pd.to_datetime(pares[-1][0]) if pares else pd.Timestamp.now()
        return {
            "timestamps_projecao": [
                (ultimo_ts + pd.Timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M:%S")
                for i in range(1, janela_horas + 1)
            ],
            "projecao": [round(ultimo, 2)] * janela_horas,
            "faixa_inferior": [round(max(0, ultimo - 2), 2)] * janela_horas,
            "faixa_superior": [round(min(100, ultimo + 2), 2)] * janela_horas,
        }

    timestamps_limpos = [p[0] for p in pares]
    valores_limpos = [p[1] for p in pares]

    df = pd.DataFrame({
        "ts": pd.to_datetime(timestamps_limpos),
        "valor": valores_limpos,
    })
    df["hora"] = df["ts"].dt.floor("h")
    media_hora = df.groupby("hora")["valor"].mean().sort_index()

    if len(media_hora) < 2:
        ultimo = float(valores_limpos[-1])
        ultimo_ts = pd.to_datetime(timestamps_limpos[-1])
        return {
            "timestamps_projecao": [
                (ultimo_ts + pd.Timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M:%S")
                for i in range(1, janela_horas + 1)
            ],
            "projecao": [round(ultimo, 2)] * janela_horas,
            "faixa_inferior": [round(max(0, ultimo - 2), 2)] * janela_horas,
            "faixa_superior": [round(min(100, ultimo + 2), 2)] * janela_horas,
        }

    x = np.arange(len(media_hora))
    y = media_hora.values.astype(float)

    coef = np.polyfit(x, y, 1)
    x_futuro = np.arange(len(media_hora), len(media_hora) + janela_horas)
    proj = np.polyval(coef, x_futuro)

    y_ajustado = np.polyval(coef, x)
    desvio = float(np.std(y - y_ajustado))

    ultimo_ts = pd.to_datetime(timestamps_limpos[-1])
    timestamps_proj = [
        (ultimo_ts + pd.Timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M:%S")
        for i in range(1, janela_horas + 1)
    ]

    return {
        "timestamps_projecao": timestamps_proj,
        "projecao": [round(float(max(0, min(100, v))), 2) for v in proj],
        "faixa_inferior": [round(float(max(0, v - desvio)), 2) for v in proj],
        "faixa_superior": [round(float(min(100, v + desvio)), 2) for v in proj],
    }


# ============================================================
# PAYLOAD / SALVAMENTO
# ============================================================
def montar_payload(mac, componente_id, componente_nome, data_str, timestamps, uso_real, proj_dados):
    return {
        "terminal": mac,
        "componente": componente_id,
        "componenteNome": componente_nome,
        "data": data_str,
        "horaAtual": timestamps[-1],
        "timestamps": timestamps,
        "usoReal": uso_real,
        "timestampsProjecao": proj_dados["timestamps_projecao"],
        "projecao": proj_dados["projecao"],
        "faixaInferior": proj_dados["faixa_inferior"],
        "faixaSuperior": proj_dados["faixa_superior"],
        "agoraTimestamp": timestamps[-1],
        "geradoEm": datetime.now(FUSO).isoformat(timespec="seconds"),
    }


def salvar_gold(payload, empresa, hospital, mac, data_str, componente_id):
    key = (
        f"bucket-gold/gestor/empresa_{empresa}/hospital_{hospital}/"
        f"{mac.replace(':', '-')}/{data_str}/{componente_id}.json"
    )
    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Salvo: {key}")


def processar_terminal_silver(empresa, hospital, mac, data_str, componentes_visiveis):
    stats = {"arquivos_totais": 0, "arquivos_novos": 0, "componentes_salvos": 0}

    keys_todas = listar_silver_do_dia(empresa, hospital, mac, data_str)
    stats["arquivos_totais"] = len(keys_todas)
    if not keys_todas:
        print(f"[{mac}] Sem CSVs no Silver para {data_str}")
        return stats

    state = carregar_state(empresa, hospital, mac, data_str, "silver")
    keys_novas = filtrar_novas(keys_todas, state["processados"])
    stats["arquivos_novos"] = len(keys_novas)

    df_agregado = pd.DataFrame(state["agregado"])
    if not df_agregado.empty:
        df_agregado["minuto"] = pd.to_datetime(df_agregado["minuto"])

    if keys_novas:
        print(f"[{mac}] {len(keys_novas)} CSVs novos de {len(keys_todas)} totais (silver)")
        df_novo = ler_csvs_silver(keys_novas)
        if not df_novo.empty:
            df_novo_agr = agregar_minuto_por_componente(df_novo)
            df_agregado = pd.concat([df_agregado, df_novo_agr], ignore_index=True)
            df_agregado = (
                df_agregado.drop_duplicates(subset=["componente", "minuto"], keep="last")
                .sort_values(["componente", "minuto"])
                .reset_index(drop=True)
            )
        state["processados"] |= set(keys_novas)
    else:
        print(f"[{mac}] Nenhum CSV novo no Silver — usando state")

    if df_agregado.empty:
        print(f"[{mac}] Sem dados agregados para {data_str}")
        return stats

    agregado_serial = [
        {
            "componente": row["componente"],
            "minuto": row["minuto"].strftime("%Y-%m-%dT%H:%M:%S"),
            "valor": float(row["valor"]),
        }
        for _, row in df_agregado.iterrows()
    ]
    salvar_state(empresa, hospital, mac, data_str, "silver",
                 state["processados"], agregado_serial)

    for comp in componentes_visiveis:
        nome_banco = comp["nome_banco"]
        nome_silver = comp["nome_silver"]
        nome_amigavel = comp["nome_amigavel"]

        sub = df_agregado[df_agregado["componente"] == nome_silver]
        if sub.empty:
            continue

        timestamps = [ts.strftime("%Y-%m-%dT%H:%M:%S") for ts in sub["minuto"]]
        uso_real = sub["valor"].round(2).tolist()

        proj = calcular_projecao(timestamps, uso_real, JANELA_PROJECAO)
        payload = montar_payload(
            mac, nome_banco, nome_amigavel, data_str,
            timestamps, uso_real, proj,
        )
        salvar_gold(payload, empresa, hospital, mac, data_str, nome_banco)
        stats["componentes_salvos"] += 1

    return stats


# ============================================================
# HANDLER — SILVER -> GOLD
# ============================================================
def lambda_handler(event, context):
    # data_str = datetime.now(FUSO).strftime("%Y/%m/%d")   # dinâmica (produção)
    data_str = event.get("data") or "2026/12/04"            # fixa para teste

    componentes_visiveis = buscar_componentes_visiveis()
    terminais = listar_todos_terminais()
    print(f"[silver] {len(terminais)} terminais, data={data_str}")

    resumo = {
        "terminais": 0, "arquivos_totais": 0, "arquivos_novos": 0,
        "componentes_salvos": 0, "erros": [],
    }

    for empresa, hospital, mac in terminais:
        try:
            st = processar_terminal_silver(
                empresa, hospital, mac, data_str, componentes_visiveis
            )
            resumo["terminais"] += 1
            resumo["arquivos_totais"] += st["arquivos_totais"]
            resumo["arquivos_novos"] += st["arquivos_novos"]
            resumo["componentes_salvos"] += st["componentes_salvos"]
        except Exception as e:
            print(f"[{mac}] ERRO silver: {e}")
            resumo["erros"].append({"mac": mac, "erro": str(e)})

    print(f"[silver] Resumo: {resumo}")
    if resumo["erros"]:
        raise RuntimeError(f"{len(resumo['erros'])} terminais falharam")
    return {"statusCode": 200, "body": resumo}