import pandas as pd
import random
import boto3
import mysql.connector
import os
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()

NOME_BUCKET = os.getenv("NOME_BUCKET")
ID_EMPRESA = 1

# --- CONFIGURAÇÃO ---
# MAC_ALVO = "02:00:00:00:02:02"
MAC_ALVO = "02:00:00:00:02:01"
DATA_SIMULACAO = datetime(2026, 12, 4)
HORA_INICIO = 0
HORA_FIM = 15

s3_client = boto3.client(
    "s3",
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    aws_session_token=os.getenv("AWS_SESSION_TOKEN"),
    region_name=os.getenv("AWS_DEFAULT_REGION")
)

PROCESSOS_VALIDOS = [
    "dicom_viewer.exe", "telemetria_srv.exe", "explorer.exe", "svchost.exe",
    "system", "dwm.exe", "winlogon.exe", "antivirus_agent.exe", "pacs_sync.exe",
    "dicom_render.exe", "orthanc_client.exe", "horus_viewer.exe", "worklist_agent.exe"
]
PROCESSOS_CRITICOS = ["chrome.exe", "firefox.exe", "utorrent.exe", "teamviewer.exe"]
def buscar_dados_terminal(mac_address):
    """Busca empresa, hospital e componentes ativos do terminal no banco."""
    try:
        conexao = mysql.connector.connect(
            host=os.getenv("DB_HOST"), user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"), database=os.getenv("DB_DATABASE"),
            port=os.getenv("DB_PORT")
        )
        cursor = conexao.cursor(dictionary=True)
        
        # Busca o equipamento
        cursor.execute("""
            SELECT id, fk_empresa, fk_hospital 
            FROM equipamento 
            WHERE LOWER(mac_address) = %s LIMIT 1
        """, (mac_address.lower(),))
        equipamento = cursor.fetchone()
        
        if not equipamento:
            return None
            
        # Busca os componentes ativos
        cursor.execute("""
            SELECT cm.identificador, cm.tipo_valor
            FROM equip_comp ec
            JOIN componente_monitorado cm ON ec.fk_componente = cm.id
            WHERE ec.fk_equipamento = %s AND ec.situacao = 'ativo'
        """, (equipamento["id"],))
        componentes = cursor.fetchall()
        
        return {
            "id": equipamento["id"],
            "fk_empresa": equipamento["fk_empresa"],
            "fk_hospital": equipamento["fk_hospital"],
            "componentes": componentes
        }
    except mysql.connector.Error as e:
        print(f"Erro no MySQL: {e}")
        return None
    finally:
        if 'conexao' in locals() and conexao.is_connected():
            cursor.close()
            conexao.close()

def gerar_valor_por_tipo(tipo_valor, hora):
    """Gera um valor baseado no tipo de valor do componente."""
    if tipo_valor == '%':
        # Curva de uso: sobe ao longo do dia
        base = 20 + (hora * 3)
        return round(min(100, max(0, base + random.uniform(-10, 10))), 2)
    elif tipo_valor == 'GHz':
        return round(random.uniform(0.8, 3.0), 2)
    elif tipo_valor == 'processos':
        return random.randint(200, 300)
    elif tipo_valor == 'bytes':
        return random.randint(1000000, 90000000)
    elif tipo_valor == 'erros':
        return 0
    elif tipo_valor == 'pacotes':
        return random.randint(100, 1000)
    elif tipo_valor == 'nucleos':
        return 4
    elif tipo_valor == 'GB':
        return round(random.uniform(1000, 100000), 2)
    elif tipo_valor == 'segundos':
        return random.randint(50000, 200000)
    else:
        return random.randint(0, 100)

def gerar_metricas(mac, data_hora, componentes):
    """Gera um DataFrame de métricas com apenas as colunas do banco."""
    dados = {
        "mac": mac,
        "horario": data_hora
    }
    
    hora = data_hora.hour
    
    for comp in componentes:
        ident = comp["identificador"]
        tipo = comp["tipo_valor"]
        dados[ident] = gerar_valor_por_tipo(tipo, hora)
        
    return pd.DataFrame([dados])

def gerar_processos(mac, id_hospital, data_hora, valor_total_cpu, valor_total_ram):
    lista = []
    qtd = random.randint(4, 8)
    ativos = random.sample(PROCESSOS_VALIDOS, k=min(qtd, len(PROCESSOS_VALIDOS)))
    
    # 5% de chance de aparecer um processo não autorizado
    if random.random() < 0.05:
        ativos.append(random.choice(PROCESSOS_CRITICOS))

    # Define os pesos de cada processo
    pesos = {}
    for nome in ativos:
        if nome in ["dicom_viewer.exe", "dicom_render.exe", "orthanc_client.exe"]:
            pesos[nome] = random.uniform(0.2, 0.4) # DICOM usa 20-40%
        elif nome in ["chrome.exe", "firefox.exe"]:
            pesos[nome] = random.uniform(0.05, 0.1)
        elif nome in ["telemetria_srv.exe", "pacs_sync.exe"]:
            pesos[nome] = random.uniform(0.05, 0.15)
        else:
            pesos[nome] = random.uniform(0.01, 0.05)
            
    # Normaliza os pesos para que a soma seja 1
    soma_pesos = sum(pesos.values())
    for nome in pesos:
        pesos[nome] /= soma_pesos

    for i in range(5):
        horario = data_hora + timedelta(seconds=i * 2)
        for nome in ativos:
            if nome in PROCESSOS_CRITICOS:
                status = random.choice(["running", "zombie", "stopped", "sleeping"])
            else:
                status = "running"
                
            if status in ["zombie", "stopped"]:
                cpu = 0.0
                mem = 0.0
            else:
                # CPU e RAM são exatamente proporcionais ao peso (sem variação)
                cpu = valor_total_cpu * pesos[nome]
                mem = valor_total_ram * pesos[nome]
                
            # Garante que não passe do limite máximo
            cpu = min(100.0, max(0.0, cpu))
            mem = min(100.0, max(0.0, mem))
                
            lista.append({
                "mac": mac, "horario": horario, "id_hospital": id_hospital,
                "pid": random.randint(1000, 9999),
                "usuario": random.choice(["SYSTEM", "Administrator", "HospitalTech"]),
                "nome_processo": nome,
                "hora_inicio_proc": data_hora - timedelta(minutes=random.randint(1, 120)),
                "status": status,
                "memoria_usada_pct": f"{mem:.2f}%",
                "cpu_usada_pct": f"{cpu:.2f}%",
                "qtd_solicitacao_leitura": random.randint(0, 1000),
                "qtd_solicitacao_escrita": random.randint(0, 1000),
                "qtd_solicitacao_outros": random.randint(0, 100),
                "bytes_leitura": random.randint(0, 1000000),
                "bytes_escrita": random.randint(0, 1000000),
                "bytes_outros": random.randint(0, 10000)
            })
    return pd.DataFrame(lista)
def salvar_s3(df, prefixo, nome_arquivo):
    csv = df.to_csv(sep=";", index=False, header=True)
    caminho = f"{prefixo}/{nome_arquivo}"
    s3_client.put_object(Bucket=NOME_BUCKET, Key=caminho, Body=csv.encode("utf-8"), ContentType="text/csv")
    return caminho

def iniciar_simulacao():
    print("🔍 Buscando dados do terminal no banco...")
    dados_terminal = buscar_dados_terminal(MAC_ALVO)
    
    if not dados_terminal:
        print(f"❌ Terminal {MAC_ALVO} não encontrado no banco.")
        return

    id_empresa = dados_terminal["fk_empresa"]
    id_hospital = dados_terminal["fk_hospital"]
    componentes = dados_terminal["componentes"]
    
    print(f"✅ Terminal: {MAC_ALVO}")
    print(f"   Empresa: {id_empresa} | Hospital: {id_hospital}")
    print(f"   Componentes ativos: {[c['identificador'] for c in componentes]}")
    print(f"📅 Simulando dia {DATA_SIMULACAO.strftime('%d/%m/%Y')} das {HORA_INICIO:02d}:00 às {HORA_FIM:02d}:00")

    ano = DATA_SIMULACAO.strftime("%Y")
    mes = DATA_SIMULACAO.strftime("%m")
    dia = DATA_SIMULACAO.strftime("%d")

    total_metricas = 0
    total_processos = 0

    for minuto in range(HORA_INICIO * 60, HORA_FIM * 60):
        data_hora = DATA_SIMULACAO + timedelta(minutes=minuto)
        timestamp_str = data_hora.strftime("%d-%m-%y_%H-%M-%S")
        
        # --- MÉTRICAS (1 arquivo a cada 5 minutos) ---
        if minuto % 5 == 0:
            df_metrica = gerar_metricas(MAC_ALVO, data_hora, componentes)
            prefixo_metrica = f"bucket-bronze/{ano}/{mes}/{dia}"
            nome_metrica = f"{id_empresa}-{MAC_ALVO.replace(':', '-')}-{timestamp_str}.csv"
            salvar_s3(df_metrica, prefixo_metrica, nome_metrica)
            total_metricas += 1
            valor_cpu = df_metrica.iloc[0].get("cpu_usada_pct", 0)
            valor_ram = df_metrica.iloc[0].get("memoria_usada_pct", 0)

            # --- PROCESSOS (1 arquivo a cada 5 minutos) ---
            df_proc = gerar_processos(MAC_ALVO, id_hospital, data_hora, valor_cpu, valor_ram)
            prefixo_proc = f"bucket-bronze/processos/{ano}/{mes}/{dia}"
            nome_proc = f"{id_empresa}-{MAC_ALVO.replace(':', '-')}-{timestamp_str}.csv"
            salvar_s3(df_proc, prefixo_proc, nome_proc)
            total_processos += 1

        if minuto % 60 == 0:
            print(f"⏰ {data_hora.strftime('%H:%M')} processado...")

    print("\n✅ SIMULAÇÃO FINALIZADA")
    print(f"Arquivos de métricas gerados: {total_metricas}")
    print(f"Arquivos de processos gerados: {total_processos}")

if __name__ == "__main__":
    iniciar_simulacao()