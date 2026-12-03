import pandas as pd
import boto3
import os
import json
from io import BytesIO
from datetime import datetime, timedelta
from dotenv import load_dotenv
import mysql.connector
import time

load_dotenv()

NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")

def conectar_banco():
    return mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE"),
        port=os.getenv("DB_PORT")
    )

def listar_todos_terminais():
    conexao = conectar_banco()
    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute("SELECT fk_empresa, fk_hospital, mac_address AS mac FROM equipamento")
        return [(row["fk_empresa"], row["fk_hospital"], row["mac"]) for row in cursor.fetchall()]
    finally:
        conexao.close()

def listar_processos_bronze(mac, data_str):
    prefixo = f"processos-bronze/{data_str}/"
    paginador = s3.get_paginator("list_objects_v2")
    arquivos = []
    for pagina in paginador.paginate(Bucket=NOME_BUCKET, Prefix=prefixo):
        for obj in pagina.get("Contents", []):
            if obj["Key"].endswith(".csv") and mac.replace(":", "-") in obj["Key"]:
                arquivos.append(obj["Key"])
    return arquivos

def ler_e_limpar_processos(mac, data_str):
    """Lê os CSVs do dia e retorna um DataFrame limpo."""
    keys = listar_processos_bronze(mac, data_str)
    if not keys:
        return pd.DataFrame()

    dfs = []
    for key in keys:
        resp = s3.get_object(Bucket=NOME_BUCKET, Key=key)
        df_temp = pd.read_csv(BytesIO(resp["Body"].read()), sep=";")
        dfs.append(df_temp)
    
    df = pd.concat(dfs, ignore_index=True)

    # Limpeza das porcentagens (ex: "12.5%" -> 12.5)
    df["memoria_usada_pct"] = df["memoria_usada_pct"].astype(str).str.replace("%", "").astype(float)
    df["cpu_usada_pct"] = df["cpu_usada_pct"].astype(str).str.replace("%", "").astype(float)
    
    df["horario"] = pd.to_datetime(df["horario"], errors="coerce")
    df = df.dropna(subset=["horario", "memoria_usada_pct", "cpu_usada_pct"])
    
    return df

# =========================================================
# GRÁFICO DE PROCESSOS (AREA EMPILHADA)
# =========================================================
def processar_gold_processos(empresa, hospital, mac, data_str):
    df = ler_e_limpar_processos(mac, data_str)
    if df.empty:
        print(f"[{mac}] Sem CSVs de processos para {data_str}")
        return

    df["minuto"] = df["horario"].dt.floor("min").dt.strftime("%H:%M")
    pivot = df.pivot_table(index="minuto", columns="nome_processo", values="memoria_usada_pct", aggfunc="mean").fillna(0)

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
        "series": series
    }

    key_gold = f"bucket-gold/empresa_{empresa}/hospital_{hospital}/{mac.replace(':', '-')}/{data_str}/processos.json"
    s3.put_object(Bucket=NOME_BUCKET, Key=key_gold, Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"), ContentType="application/json")
    print(f"Salvo Gold (Gráfico): {key_gold}")

# =========================================================
# ALERTAS (LÓGICA DE AGRUPAMENTO)
# =========================================================
def processar_gold_alertas(empresa, hospital, mac, data_str):
    df = ler_e_limpar_processos(mac, data_str)
    if df.empty:
        return

    # 1. Filtrar apenas o que é anormal (Travado ou Uso > 90%)
    # Consideramos "anormal" se o status não for 'running' OU se cpu > 90 OU memória > 90
    # Apenas zombie ou stopped são status de travamento real
    condicao_anormal = (
        (df["status"].isin(["zombie", "stopped"])) | 
        (df["cpu_usada_pct"] >= 90) | 
        (df["memoria_usada_pct"] >= 90)
    )
    df_alertas = df[condicao_anormal].copy()

    if df_alertas.empty:
        # Se não tem alerta, salvamos um JSON vazio para o front saber que está tudo bem
        payload = {"terminal": mac, "data": data_str, "alertas": []}
        key_gold = f"bucket-gold/empresa_{empresa}/hospital_{hospital}/{mac.replace(':', '-')}/{data_str}/processos_alertas.json"
        s3.put_object(Bucket=NOME_BUCKET, Key=key_gold, Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
        print(f"Salvo Gold (Alertas Vazios): {key_gold}")
        return

    # 2. Ordenar por processo e horário
    df_alertas = df_alertas.sort_values(by=["nome_processo", "horario"])

    # 3. Criar a lógica de agrupamento (Agrupamento por Interrupção)
    alertas_finais = []
    processo_atual = None
    ultimo_horario = None

    for _, row in df_alertas.iterrows():
        proc = row["nome_processo"]
        horario = row["horario"]
        
        # Definição do motivo
        motivo = ""
        if row["status"] in ["zombie", "stopped"]:
            motivo = f"Processo travado (status: {row['status']})"
        elif row["cpu_usada_pct"] >= 90:
            motivo = f"Uso crítico de CPU ({row['cpu_usada_pct']:.1f}%)"
        elif row["memoria_usada_pct"] >= 90:
            motivo = f"Uso crítico de Memória ({row['memoria_usada_pct']:.1f}%)"

        # Se for um novo processo OU se a diferença de tempo for maior que 5 minutos (interrupção)
        if proc != processo_atual or (horario - ultimo_horario).total_seconds() > 300:
            # Fecha o alerta anterior se existir
            if processo_atual is not None:
                alertas_finais.append({
                    "processo": processo_atual,
                    "motivo": motivo_anterior,
                    "horario_inicio": inicio_alerta.strftime("%H:%M"),
                    "horario_fim": ultimo_horario.strftime("%H:%M")
                })
            
            # Começa um novo alerta
            processo_atual = proc
            inicio_alerta = horario
            motivo_anterior = motivo
        
        ultimo_horario = horario

    # Adiciona o último alerta depois que o loop termina
    if processo_atual is not None:
        alertas_finais.append({
            "processo": processo_atual,
            "motivo": motivo_anterior,
            "horario_inicio": inicio_alerta.strftime("%H:%M"),
            "horario_fim": ultimo_horario.strftime("%H:%M")
        })

    # Limita a apenas os últimos 10 alertas para não lotar a tela
    alertas_finais = alertas_finais[-10:]

    payload = {
        "terminal": mac,
        "data": data_str,
        "alertas": alertas_finais
    }

    key_gold = f"bucket-gold/empresa_{empresa}/hospital_{hospital}/{mac.replace(':', '-')}/{data_str}/processos_alertas.json"
    s3.put_object(Bucket=NOME_BUCKET, Key=key_gold, Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"), ContentType="application/json")
    print(f"Salvo Gold (Alertas): {key_gold}")

# =========================================================
# ORQUESTRAÇÃO
# =========================================================
if __name__ == "__main__":
    while True:
        try:
            hoje = datetime.now().strftime("%Y/%m/%d")
            print(f"\n--- Processando dia: {hoje} ---")
            
            terminais = listar_todos_terminais()
            print(f"Encontrados {len(terminais)} terminais no banco.")

            for empresa, hospital, mac in terminais:
                print(f"Verificando processos do terminal: {mac}")
                
                # Gera os dois arquivos
                processar_gold_processos(empresa, hospital, mac, hoje)
                processar_gold_alertas(empresa, hospital, mac, hoje)

            print("Processamento de processos concluído. Aguardando 1 minuto...")
            time.sleep(60)

        except KeyboardInterrupt:
            print("Encerrado pelo usuário.")
            break
        except Exception as e:
            print(f"Erro no loop principal: {e}")
            time.sleep(60)