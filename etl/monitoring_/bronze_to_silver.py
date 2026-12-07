import pandas as pd
import boto3
import os
from io import BytesIO
from dotenv import load_dotenv
import time
import mysql.connector
from datetime import datetime

load_dotenv()

NOME_BUCKET = os.getenv("NOME_BUCKET")
print(f"Bucket: {NOME_BUCKET}")
s3 = boto3.client("s3")



def conectar_banco():
    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE"),
        port= os.getenv("DB_PORT")
    )

    return conexao




def buscar_arquivos_bronze():
    arquivos = []

    hoje = datetime.now().strftime("%Y/%m/%d")
    prefixo_hoje = f"bucket-bronze/{hoje}/"
    
    resposta = s3.get_paginator("list_objects_v2")

    # procura os arquivos da Bronze
    for pagina in resposta.paginate(
        Bucket=NOME_BUCKET,
        Prefix=prefixo_hoje
    ):
        for objeto in pagina.get("Contents", []):
            caminho = objeto["Key"]

            if not caminho.endswith(".csv"):
                continue

            arquivos.append(caminho)

    return arquivos





def tratar_dados(caminho_csv):
    arquivo = s3.get_object(Bucket=NOME_BUCKET, Key=caminho_csv)

    df = pd.read_csv(BytesIO(arquivo["Body"].read()), sep=";") 

    # --- DEBUG ---
    print("COLUNAS LIDAS:", df.columns.tolist())
    print("PRIMEIRA LINHA ANTES DO MELT:")
    print(df.head(1).to_dict('records'))
    # -------------

    df = df.melt(
        id_vars=["mac", "horario"], 
        var_name="componente", 
        value_name="valor" 
    )

    df["horario"] = pd.to_datetime(df["horario"], errors="coerce") 
    df["valor"] = pd.to_numeric(df["valor"], errors="coerce") 

    # --- DEBUG ---
    print("QUANTIDADE DE NaNs EM 'valor':", df["valor"].isna().sum())
    print("QUANTIDADE DE NaNs EM 'horario':", df["horario"].isna().sum())
    print("TOTAL DE LINHAS APÓS MELT:", len(df))
    # -------------

    df = df.dropna() 
    df = df.drop_duplicates() 

    return df

def montar_caminho_silver(df, caminho_bronze):

    empresa = int(df["id_empresa"].iloc[0]) # iloc peca os dados da primeira linha
    hospital = int(df["id_hospital"].iloc[0])
    mac = df["mac"].iloc[0]

    mac = mac.replace(":", "-") # troca : por - prann dar erro de pasta

    partes = caminho_bronze.split("/")

    ano = partes[1]
    mes = partes[2]
    dia = partes[3]
    arquivo = partes[4]

    caminho = f"bucket-silver/empresa_{empresa}/hospital_{hospital}/{mac}/{ano}/{mes}/{dia}/{arquivo}"

    return caminho


def arquivo_ja_processado(caminho_silver): # le o arquivo e ve se ja tem no silver 

    try:
        s3.head_object(
            Bucket=NOME_BUCKET,
            Key=caminho_silver
        )

        return True

    except s3.exceptions.ClientError as erro:
        if erro.response["Error"]["Code"] == "404":
            return False

        raise



def buscar_limites():
    conexao = conectar_banco()

    try:
        cursor = conexao.cursor(dictionary=True)

        consulta = "select e.mac_address as mac, cm.identificador as componente, ec.limite_min, ec.limite_max from equip_comp ec join equipamento e on ec.fk_equipamento = e.id join componente_monitorado cm on ec.fk_componente = cm.id where ec.situacao = 'ativo'  "

        cursor.execute(consulta)
        limites = cursor.fetchall()
        cursor.close()

        return pd.DataFrame(
            limites,
            columns=["mac", "componente", "limite_min", "limite_max"]
        )

    finally:
        conexao.close()




def verificar_alertas(df, limites):

    # junta os dados coletados com os limites do banco
    df = df.merge(limites, on=["mac", "componente"], how="left")

    # cria a coluna de status
    df["status"] = "Normal"

    # percorre cada linha do df
    for indice, linha in df.iterrows():

        valor = linha["valor"]
        minimo = linha["limite_min"]
        maximo = linha["limite_max"]

        if pd.isna(minimo) and pd.isna(maximo): # isna verifica se valor esta vazio
            df.at[indice, "status"] = "Sem limite"

        elif pd.notna(minimo) and valor < minimo: # verifica se valor é preenchido
            df.at[indice, "status"] = "Alerta"

        elif pd.notna(maximo) and valor > maximo:
            df.at[indice, "status"] = "Alerta"

    quantidade_alertas = (df["status"] == "Alerta").sum()

    print(f"alertas encontrados: {quantidade_alertas}")

    return df


def buscar_equipamentos():
    conexao = conectar_banco()

    try:
        cursor = conexao.cursor(dictionary=True)

        cursor.execute("select mac_address as mac, fk_empresa as id_empresa, fk_hospital AS id_hospital from equipamento")

        equipamentos = cursor.fetchall()
        cursor.close()

        return pd.DataFrame(
            equipamentos,
            columns=["mac", "id_empresa", "id_hospital"]
        )

    finally:
        conexao.close()


def salvar_silver(df, caminho_silver):

    df = df[[
        "id_empresa", "id_hospital", "mac",
        "horario", "componente", "valor",
        "limite_min", "limite_max", "status"
    ]]

    csv = df.to_csv(index=False, sep=";")

    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=caminho_silver,
        Body=csv.encode("utf-8")
    )

    print(f"Salvo na Silver: {caminho_silver}")







def iniciar_tratamento():
    while True:
        try:
            arquivos = buscar_arquivos_bronze()
            print(f"Encontrados {len(arquivos)} arquivos no Bronze.") # <--- NOVO

            limites = buscar_limites()
            equipamentos = buscar_equipamentos()

            for caminho in arquivos:
                # Filtra só os de hoje para não poluir o log
                # if "2026/12/01" in caminho:
                print(f"\n--- Analisando: {caminho} ---") # <--- NOVO
                
                dados = tratar_dados(caminho)

                if dados.empty:
                    print("-> PULOU: dados.empty() (nenhum dado válido lido do CSV)") # <--- NOVO
                    continue

                dados["mac"] = dados["mac"].str.upper()

                dados = dados.merge(equipamentos, on="mac", how="left")

                if dados[["id_empresa", "id_hospital"]].isna().any().any():
                    print("-> PULOU: Equipamento sem empresa ou hospital (merge falhou)") # <--- NOVO
                    continue

                caminho_silver = montar_caminho_silver(dados, caminho)

                if arquivo_ja_processado(caminho_silver):
                    print(f"-> PULOU: Já existe no Silver: {caminho_silver}") # <--- NOVO
                    continue

                dados = verificar_alertas(dados, limites)
                salvar_silver(dados, caminho_silver)
                print(f"-> SALVOU: {caminho_silver}") # <--- NOVO

            print("verificação finalizada")
            time.sleep(60)

        except KeyboardInterrupt:
            print("tratamento encerrado")
            break
        except Exception as erro:
            print(f"erro no tratamento: {erro}")
            time.sleep(60)




if __name__ == "__main__":
    iniciar_tratamento()
