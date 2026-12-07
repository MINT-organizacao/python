import os
import json
import time
import numpy as np
import pandas as pd
import boto3
import mysql.connector
from io import BytesIO
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

# ============================================================
# CONFIGURAÇÕES
# ============================================================
NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")

DATA_FIXA = "2026/12/04"                 # mantido hardcoded para teste
JANELA_PROJECAO = 5                      # horas

INTERVALO_SILVER = 300                   # 5 min  -> Silver -> Gold
INTERVALO_PROCESSOS = 60                 # 1 min  -> Processos / Alertas

# DIR_STATE = "./state"                    # state local (mesmo dir de execução)
# os.makedirs(DIR_STATE, exist_ok=True)

VALIDAR_INCREMENTAL = os.getenv("VALIDAR_INCREMENTAL", "1") == "1"
VALIDAR_A_CADA_N_CICLOS = 10             # valida após N ciclos (0 = desativa)


# ============================================================
# BANCO DE DADOS
# ============================================================
def conectar_banco():
    return mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE"),
        port=os.getenv("DB_PORT"),
    )


def buscar_componentes_visiveis():
    conexao = conectar_banco()
    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute("""
            SELECT identificador, nome
            FROM componente_monitorado
            WHERE tipo_valor NOT IN ('bytes', 'erros', 'pacotes')
        """)
        linhas = cursor.fetchall()
    finally:
        conexao.close()

    return [
        {
            "nome_banco": row["identificador"],
            "nome_silver": row["identificador"],
            "nome_amigavel": row["nome"],
        }
        for row in linhas
    ]


def listar_todos_terminais():
    conexao = conectar_banco()
    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute(
            "SELECT fk_empresa, fk_hospital, mac_address AS mac FROM equipamento"
        )
        rows = cursor.fetchall()
    finally:
        conexao.close()

    return [(r["fk_empresa"], r["fk_hospital"], r["mac"]) for r in rows]


# ============================================================
# STATE NO S3 (checkpoint + agregado)
# ============================================================
PREFIXO_STATE = "bucket-gold/state"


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
        "atualizadoEm": datetime.now().isoformat(timespec="seconds"),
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


def listar_processos_bronze(mac, data_str):
    prefixo = f"bucket-bronze/processos/{data_str}/"
    paginador = s3.get_paginator("list_objects_v2")
    arquivos = []
    for pagina in paginador.paginate(Bucket=NOME_BUCKET, Prefix=prefixo):
        for obj in pagina.get("Contents", []):
            if obj["Key"].endswith(".csv") and mac.replace(":", "-") in obj["Key"]:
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
        .mean()
        .round(2)
        .reset_index()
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
        "faixa_superior": [round(float(min(100, v + desvio))), 2] if False else [
            round(float(min(100, v + desvio)), 2) for v in proj
        ],
    }


# ============================================================
# ETAPA 1: SILVER -> GOLD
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
        "geradoEm": datetime.now().isoformat(timespec="seconds"),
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
    """
    Retorna dict com métricas do ciclo para o resumo:
    {"arquivos_totais": N, "arquivos_novos": M, "componentes_salvos": K}
    """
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

    # serializa state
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

    # gera payloads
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
# ETAPA 2: BRONZE PROCESSOS -> GOLD
# ============================================================
def _limpar_processos(df):
    df = df.copy()
    df["memoria_usada_pct"] = df["memoria_usada_pct"].astype(str).str.replace("%", "").astype(float)
    df["cpu_usada_pct"] = df["cpu_usada_pct"].astype(str).str.replace("%", "").astype(float)
    df["horario"] = pd.to_datetime(df["horario"], errors="coerce")
    return df.dropna(subset=["horario", "memoria_usada_pct", "cpu_usada_pct"])


def _obter_df_processos(empresa, hospital, mac, data_str):
    """
    Retorna (DataFrame do dia, stats).
    stats = {"arquivos_totais": N, "arquivos_novos": M}
    """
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
            df_cache.drop_duplicates(
                subset=["horario", "nome_processo"],  # sem duplicata, conforme confirmado
                keep="last",
            )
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


def processar_gold_processos(empresa, hospital, mac, data_str):
    df, stats = _obter_df_processos(empresa, hospital, mac, data_str)
    if df.empty:
        print(f"[{mac}] Sem dados de processos para {data_str}")
        return stats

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
    return stats


def processar_gold_alertas(empresa, hospital, mac, data_str):
    df, stats = _obter_df_processos(empresa, hospital, mac, data_str)
    if df.empty:
        return stats

    condicao_anormal = (
        (df["status"].isin(["zombie", "stopped"])) |
        (df["cpu_usada_pct"] >= 90) |
        (df["memoria_usada_pct"] >= 90)
    )
    df_alertas = df[condicao_anormal].copy()

    key_gold = (
        f"bucket-gold/gestor/empresa_{empresa}/hospital_{hospital}/"
        f"{mac.replace(':', '-')}/{data_str}/processos_alertas.json"
    )

    if df_alertas.empty:
        payload = {"terminal": mac, "data": data_str, "alertas": []}
        s3.put_object(
            Bucket=NOME_BUCKET, Key=key_gold,
            Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
        print(f"Salvo Gold (Alertas Vazios): {key_gold}")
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
        Bucket=NOME_BUCKET, Key=key_gold,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Salvo Gold (Alertas): {key_gold}")
    return stats


# ============================================================
# VALIDAÇÃO INCREMENTAL
# ============================================================
def _reler_silver_completo(empresa, hospital, mac, data_str):
    keys = listar_silver_do_dia(empresa, hospital, mac, data_str)
    if not keys:
        return pd.DataFrame()
    df = ler_csvs_silver(keys)
    if df.empty:
        return df
    return agregar_minuto_por_componente(df).sort_values(["componente", "minuto"]).reset_index(drop=True)


def _reler_processos_completo(mac, data_str):
    keys = listar_processos_bronze(mac, data_str)
    if not keys:
        return pd.DataFrame()
    dfs = []
    for key in keys:
        resp = s3.get_object(Bucket=NOME_BUCKET, Key=key)
        dfs.append(pd.read_csv(BytesIO(resp["Body"].read()), sep=";"))
    df = _limpar_processos(pd.concat(dfs, ignore_index=True))
    return (
        df.drop_duplicates(subset=["horario", "nome_processo"], keep="last")
        .sort_values("horario")
        .reset_index(drop=True)
    )


def validar_incremental(terminais, data_str):
    print("\n" + "=" * 60)
    print("VALIDAÇÃO INCREMENTAL")
    print("=" * 60)

    total_ok = 0
    total_falha = 0

    for empresa, hospital, mac in terminais:
        # --- Silver ---
        state_silver = carregar_state(empresa, hospital, mac, data_str, "silver")
        df_state = pd.DataFrame(state_silver["agregado"])
        df_full = _reler_silver_completo(empresa, hospital, mac, data_str)

        if df_full.empty and df_state.empty:
            print(f"[{mac}] silver: ambos vazios — OK")
            total_ok += 1
        elif df_full.empty or df_state.empty:
            print(f"[{mac}] silver: FALHA (state vazio={df_state.empty}, full vazio={df_full.empty})")
            total_falha += 1
        else:
            df_state["minuto"] = pd.to_datetime(df_state["minuto"])
            df_state = df_state.sort_values(["componente", "minuto"]).reset_index(drop=True)
            df_state["valor"] = df_state["valor"].astype(float).round(2)
            df_full["valor"] = df_full["valor"].astype(float).round(2)

            mesmas_linhas = len(df_state) == len(df_full)
            valores_iguais = mesmas_linhas and np.allclose(
                df_state["valor"].values, df_full["valor"].values, atol=0.01
            )
            chaves_iguais = mesmas_linhas and (
                (df_state["componente"].values == df_full["componente"].values).all()
                and (df_state["minuto"].values == df_full["minuto"].values).all()
            )

            if chaves_iguais and valores_iguais:
                print(f"[{mac}] silver: OK ({len(df_full)} linhas)")
                total_ok += 1
            else:
                print(
                    f"[{mac}] silver: FALHA "
                    f"(state={len(df_state)} linhas, full={len(df_full)} linhas, "
                    f"chaves_ok={chaves_iguais}, valores_ok={valores_iguais})"
                )
                total_falha += 1

        # --- Processos ---
        state_proc = carregar_state(empresa, hospital, mac, data_str, "processos")
        df_state_p = pd.DataFrame(state_proc["agregado"])
        df_full_p = _reler_processos_completo(mac, data_str)

        if df_full_p.empty and df_state_p.empty:
            print(f"[{mac}] processos: ambos vazios — OK")
            total_ok += 1
        elif df_full_p.empty or df_state_p.empty:
            print(f"[{mac}] processos: FALHA (state vazio={df_state_p.empty}, full vazio={df_full_p.empty})")
            total_falha += 1
        else:
            df_state_p["horario"] = pd.to_datetime(df_state_p["horario"])
            df_state_p = df_state_p.sort_values(["horario", "nome_processo"]).reset_index(drop=True)
            df_full_p = df_full_p.sort_values(["horario", "nome_processo"]).reset_index(drop=True)

            mesmas_linhas = len(df_state_p) == len(df_full_p)
            ok = mesmas_linhas
            if ok:
                ok = (
                    (df_state_p["horario"].values == df_full_p["horario"].values).all()
                    and (df_state_p["nome_processo"].values == df_full_p["nome_processo"].values).all()
                    and np.allclose(
                        df_state_p["memoria_usada_pct"].astype(float).values,
                        df_full_p["memoria_usada_pct"].astype(float).values,
                        atol=0.01,
                    )
                )
            if ok:
                print(f"[{mac}] processos: OK ({len(df_full_p)} linhas)")
                total_ok += 1
            else:
                print(
                    f"[{mac}] processos: FALHA "
                    f"(state={len(df_state_p)} linhas, full={len(df_full_p)} linhas)"
                )
                total_falha += 1

    print("-" * 60)
    print(f"VALIDAÇÃO: {total_ok} OK / {total_falha} FALHA")
    print("=" * 60 + "\n")


# ============================================================
# LOOP PRINCIPAL — DOIS INTERVALOS
# ============================================================
def iniciar():
    print(f"Iniciando. Data fixa: {DATA_FIXA}")
    print(f"Silver -> Gold: a cada {INTERVALO_SILVER}s")
    print(f"Processos/Alertas: a cada {INTERVALO_PROCESSOS}s")
    # print(f"State local em: {os.path.abspath(DIR_STATE)}")
    print(f"State em: s3://{NOME_BUCKET}/{PREFIXO_STATE}/")
    print(f"Validação incremental: {'ON' if VALIDAR_INCREMENTAL else 'OFF'}")
    print()

    ultimo_silver = 0.0
    ultimo_processos = 0.0
    ciclo = 0

    while True:
        try:
            agora = time.time()
            ciclo += 1

            executar_silver = (agora - ultimo_silver) >= INTERVALO_SILVER
            executar_processos = (agora - ultimo_processos) >= INTERVALO_PROCESSOS

            # se ambos caíram, roda nessa ordem (Silver primeiro)
            if not executar_silver and not executar_processos:
                time.sleep(1)
                continue

            t_inicio = time.time()
            print(f"\n{'=' * 60}")
            print(f"CICLO {ciclo} — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print(f"{'=' * 60}")

            componentes_visiveis = buscar_componentes_visiveis()
            terminais = listar_todos_terminais()
            print(f"Terminais: {len(terminais)} | Componentes: {len(componentes_visiveis)}")

            resumo = {
                "silver": {"terminais": 0, "arquivos_totais": 0, "arquivos_novos": 0,
                           "componentes_salvos": 0, "erros": 0},
                "processos": {"terminais": 0, "arquivos_totais": 0, "arquivos_novos": 0,
                              "erros": 0},
            }

            for empresa, hospital, mac in terminais:
                # ---------------- Silver -> Gold ----------------
                if executar_silver:
                    try:
                        st = processar_terminal_silver(
                            empresa, hospital, mac, DATA_FIXA, componentes_visiveis
                        )
                        resumo["silver"]["terminais"] += 1
                        resumo["silver"]["arquivos_totais"] += st["arquivos_totais"]
                        resumo["silver"]["arquivos_novos"] += st["arquivos_novos"]
                        resumo["silver"]["componentes_salvos"] += st["componentes_salvos"]
                    except Exception as e:
                        print(f"[{mac}] ERRO silver: {e}")
                        resumo["silver"]["erros"] += 1

                # ---------------- Processos / Alertas ----------------
                if executar_processos:
                    try:
                        st_p = processar_gold_processos(empresa, hospital, mac, DATA_FIXA)
                        # _obter_df_processos é chamado de novo em alertas; o state já
                        # está quente, então o 2º call não baixa nada novo do S3
                        st_a = processar_gold_alertas(empresa, hospital, mac, DATA_FIXA)
                        # stats do "gráfico" e "alertas" são os mesmos (mesma chamada interna)
                        resumo["processos"]["terminais"] += 1
                        resumo["processos"]["arquivos_totais"] += st_p["arquivos_totais"]
                        resumo["processos"]["arquivos_novos"] += st_p["arquivos_novos"]
                    except Exception as e:
                        print(f"[{mac}] ERRO processos: {e}")
                        resumo["processos"]["erros"] += 1

            duracao = time.time() - t_inicio

            # ---------------- Resumo do ciclo ----------------
            print(f"\n--- RESUMO CICLO {ciclo} (duração {duracao:.2f}s) ---")
            if executar_silver:
                s = resumo["silver"]
                print(
                    f"  Silver->Gold   : {s['terminais']} terminais | "
                    f"{s['arquivos_novos']} arquivos novos / {s['arquivos_totais']} totais | "
                    f"{s['componentes_salvos']} componentes salvos | "
                    f"{s['erros']} erros"
                )
            else:
                print(f"  Silver->Gold   : (pulado, próximo em {INTERVALO_SILVER - (agora - ultimo_silver):.0f}s)")
            if executar_processos:
                p = resumo["processos"]
                print(
                    f"  Processos      : {p['terminais']} terminais | "
                    f"{p['arquivos_novos']} arquivos novos / {p['arquivos_totais']} totais | "
                    f"{p['erros']} erros"
                )
            else:
                print(f"  Processos      : (pulado, próximo em {INTERVALO_PROCESSOS - (agora - ultimo_processos):.0f}s)")

            if executar_silver:
                ultimo_silver = agora
            if executar_processos:
                ultimo_processos = agora

            # ---------------- Validação ----------------
            if (
                VALIDAR_INCREMENTAL
                and VALIDAR_A_CADA_N_CICLOS > 0
                and ciclo % VALIDAR_A_CADA_N_CICLOS == 0
            ):
                validar_incremental(terminais, DATA_FIXA)

        except KeyboardInterrupt:
            print("\nEncerrado pelo usuário.")
            break
        except Exception as e:
            print(f"Erro no loop principal: {e}")
            time.sleep(INTERVALO_PROCESSOS)


if __name__ == "__main__":
    iniciar()