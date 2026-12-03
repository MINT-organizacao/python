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

NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")

INTERVALO_EXECUCAO = 300   # 5 minutos
JANELA_PROJECAO = 5        # 5 horas à frente


# =========================================================
# MAPEAMENTO DINÂMICO (lido do banco)
# =========================================================
def conectar_banco():
    return mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE"),
        port= os.getenv("DB_PORT")

    )


def buscar_componentes_visiveis():
    conexao = conectar_banco()
    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute("""
            SELECT identificador, nome
            FROM componente_monitorado
            WHERE tipo_valor NOT IN('bytes', 'erros', 'pacotes')
        """)
        linhas = cursor.fetchall()
    finally:
        conexao.close()

    resultado = []
    for row in linhas:
        # Agora usamos o identificador do banco direto, pois o Silver já está com esse nome
        resultado.append({
            "nome_banco": row["identificador"],
            "nome_silver": row["identificador"], # <--- MUDANÇA AQUI
            "nome_amigavel": row["nome"]
        })

    return resultado

def buscar_terminais_do_hospital(id_hospital):
    conexao = conectar_banco()
    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute(
            "SELECT mac_address AS mac FROM equipamento WHERE fk_hospital = %s",
            (id_hospital,),
        )
        return [row["mac"] for row in cursor.fetchall()]
    finally:
        conexao.close()


def listar_todos_terminais():
    conexao = conectar_banco()
    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute(
            "SELECT fk_empresa, fk_hospital, mac_address AS mac FROM equipamento"
        )
        return [
            (row["fk_empresa"], row["fk_hospital"], row["mac"])
            for row in cursor.fetchall()
        ]
    finally:
        conexao.close()


# =========================================================
# LEITURA DO SILVER
# =========================================================
def listar_silver_do_dia(empresa, hospital, mac, data_str):
    """data_str no formato 'AAAA/MM/DD'."""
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


# =========================================================
# AGREGAÇÃO (MINUTO A MINUTO)
# =========================================================
def agregar_por_minuto(df, componente_silver):
    """
    Junta as ~5 amostras de cada minuto em 1 ponto (média).
    Retorna (timestamps, valores), ambos com N elementos.
    """
    df_comp = df[df["componente"] == componente_silver].copy()
    if df_comp.empty:
        return [], []

    df_comp["horario"] = pd.to_datetime(df_comp["horario"], errors="coerce")
    df_comp = df_comp.dropna(subset=["horario"])
    if df_comp.empty:
        return [], []

    df_comp["minuto"] = df_comp["horario"].dt.floor("min")

    agregado = (
        df_comp.groupby("minuto")["valor"]
        .mean()
        .round(2)
        .sort_index()
    )

    timestamps = [ts.strftime("%Y-%m-%dT%H:%M:%S") for ts in agregado.index]
    valores = agregado.tolist()
    return timestamps, valores


# =========================================================
# PROJEÇÃO (regressão em cima das horas)
# =========================================================
def calcular_projecao(timestamps_minutos, uso_real_minutos, janela_horas):
    """
    Agrupa os minutos em horas (média) e faz regressão linear.
    Retorna projeção, faixa inferior, faixa superior e timestamps futuros.

    Casos tratados:
    - 0 ou 1 ponto válido: repete o último valor (ou 0) com faixa ±2.
    - 1 hora de histórico: não dá para projetar reta, repete o último valor com faixa ±2.
    - 2+ horas de histórico: regressão linear normal.
    """
    # ---------- Limpeza defensiva ----------
    pares = [
        (ts, v) for ts, v in zip(timestamps_minutos, uso_real_minutos)
        if v is not None
        and not (isinstance(v, float) and (np.isnan(v) or np.isinf(v)))
    ]

    if len(pares) < 2:
        # Sem dados suficientes: repete o último valor válido (ou 0)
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

    # ---------- Agregação por hora ----------
    df = pd.DataFrame({
        "ts": pd.to_datetime(timestamps_limpos),
        "valor": valores_limpos,
    })
    df["hora"] = df["ts"].dt.floor("h")
    media_hora = df.groupby("hora")["valor"].mean().sort_index()

    # ---------- Verifica se há horas suficientes para regressão ----------
    if len(media_hora) < 2:
        # Só 1 hora de histórico: não dá para projetar reta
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

    # ---------- Regressão linear ----------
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
        "projecao": [round(float(v), 2) for v in proj],
        "faixa_inferior": [round(float(max(0, v - desvio)), 2) for v in proj],
        "faixa_superior": [round(float(min(100, v + desvio)), 2) for v in proj],
    }


# =========================================================
# PAYLOAD / SALVAMENTO NO GOLD
# =========================================================

def montar_payload(mac, componente_id, componente_nome, data_str, timestamps, uso_real, proj_dados):
    return {
        "terminal": mac,
        "componente": componente_id,        # "memoria_usada_pct"
        "componenteNome": componente_nome,  # "RAM usada"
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
        f"bucket-gold/empresa_{empresa}/hospital_{hospital}/"
        f"{mac.replace(':', '-')}/{data_str}/{componente_id}.json"
    )
    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Salvo: {key}")


# =========================================================
# ORQUESTRAÇÃO
# =========================================================
def processar_terminal(empresa, hospital, mac, data_str, componentes_visiveis):
    keys = listar_silver_do_dia(empresa, hospital, mac, data_str)
    if not keys:
        print(f"[{mac}] Sem CSVs no Silver para {data_str}")
        return

    df = ler_csvs_silver(keys)
    if df.empty:
        return

    for comp in componentes_visiveis:
        nome_banco = comp["nome_banco"]
        nome_silver = comp["nome_silver"]
        nome_amigavel = comp["nome_amigavel"]

        # 1. Busca os dados no CSV usando o nome ANTIGO (ram_percent)
        timestamps, uso_real = agregar_por_minuto(df, nome_silver)
        
        if not uso_real:
            print(f"[{mac}] Sem dados para {nome_banco} (tentou buscar como {nome_silver})")
            continue

        # 2. Calcula a projeção
        proj = calcular_projecao(timestamps, uso_real, JANELA_PROJECAO)
        
        # 3. Monta o payload com o nome NOVO do banco
        payload = montar_payload(
            mac, 
            nome_banco,       # O JSON terá "componente": "memoria_usada_pct"
            nome_amigavel, 
            data_str,
            timestamps, uso_real, proj,
        )
        
        # 4. Salva no S3 com o nome NOVO (memoria_usada_pct.json)
        salvar_gold(payload, empresa, hospital, mac, data_str, nome_banco)
def iniciar():
    while True:
        try:
            hoje = datetime.now().strftime("%Y/%m/%d")
            componentes_visiveis = buscar_componentes_visiveis()
            terminais = listar_todos_terminais()

            for empresa, hospital, mac in terminais:
                processar_terminal(empresa, hospital, mac, hoje, componentes_visiveis)

            print("Silver -> Gold concluído.")
            time.sleep(INTERVALO_EXECUCAO)

        except KeyboardInterrupt:
            print("Encerrado.")
            break
        except Exception as e:
            print(f"Erro: {e}")
            time.sleep(INTERVALO_EXECUCAO)


if __name__ == "__main__":
    iniciar()