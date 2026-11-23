import pandas as pd
import boto3
import os
from io import BytesIO
from dotenv import load_dotenv
import time
import mysql.connector

load_dotenv()

NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")



def conectar_banco():
    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE")
    )

    return conexao




def buscar_arquivos_bronze():
    arquivos = []

    # pega tods os arquivos do silvet e lista em paginas
    resposta = s3.get_paginator("list_objects_v2")

    datas = []

    for pagina in resposta.paginate(
        Bucket=NOME_BUCKET,
        Prefix="bucket-silver/"
    ):
        for objeto in pagina.get("Contents", []):
            caminho = objeto["Key"]

            partes = caminho.split("/")

            if len(partes) >= 5 and partes[1].isdigit() and partes[2].isdigit() and partes[3].isdigit():
                data = "/".join(partes[1:4])
                datas.append(data)


    # descobre a última data processada
    ultima_data = max(datas) if datas else None
    print("Última data da Silver:", ultima_data)

    # procura arquivos da bronze a partir dessa data
    for pagina in resposta.paginate(
        Bucket=NOME_BUCKET,
        Prefix="bucket-bronze/"
    ):
        for objeto in pagina.get("Contents", []):
            caminho = objeto["Key"]
            # print("Arquivo encontrado na Bronze:", caminho)

            if not caminho.endswith(".csv"):
                continue

            data_arquivo = caminho[14:24]

            if ultima_data is None or data_arquivo >= ultima_data:
                arquivos.append(caminho)

    return arquivos





def tratar_dados(caminho_csv):
    arquivo = s3.get_object(Bucket=NOME_BUCKET, Key=caminho_csv)

    df = pd.read_csv(BytesIO(arquivo["Body"].read()), sep=";") #le o csv e tranforma em data.frame

    df = df.melt(
        id_vars=["mac", "horario"], #colunas que vao ser fixas
        var_name="componente", #nome da coluna que guarda o comp
        value_name="valor" #nome da coluna que guarda valor
    )

    df["horario"] = pd.to_datetime(df["horario"], errors="coerce") #deixa horario padrao
    df["valor"] = pd.to_numeric(df["valor"], errors="coerce") #garante q tudo é numero

    df = df.dropna() #remove coleta invalida
    df = df.drop_duplicates() #remove duplicado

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
    while True: # mantem ela funcionando
        try:
            arquivos = buscar_arquivos_bronze()

            limites = buscar_limites()
            equipamentos = buscar_equipamentos()

            for caminho in arquivos:

                dados = tratar_dados(caminho)

                if dados.empty:
                    continue

                # add empresa e hospital
                dados = dados.merge(
                    equipamentos,
                    on="mac",
                    how="left"
                )

                # verifica se achou empr e hosp
                if dados[["id_empresa", "id_hospital"]].isna().any().any():
                    print("Equipamento sem empresa ou hospital:", caminho)
                    continue

                # fala o caminho certo
                caminho_silver = montar_caminho_silver(dados, caminho)

                # verifica se ja foi tratado
                if arquivo_ja_processado(caminho_silver):
                    continue

                dados = verificar_alertas(dados, limites)

                salvar_silver(dados, caminho_silver)

            print("verificação finalizada")
            time.sleep(60)

        except KeyboardInterrupt: # se der ctrl + c encerra
            print("tratamento encerrado")
            break

        except Exception as erro: # se tiver algum erro avisa
            print(f"erro no tratamento: {erro}")
            time.sleep(60)





if __name__ == "__main__":
    iniciar_tratamento()
