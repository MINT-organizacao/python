import pandas as pd
import numpy as np
import json
import boto3
import os
import mysql.connector
from io import StringIO

# Carrega o .env apenas na execução local
if not os.getenv("AWS_LAMBDA_FUNCTION_NAME"):
    from pathlib import Path
    from dotenv import load_dotenv

    BASE = Path(__file__).resolve().parents[2]
    load_dotenv(BASE / ".env")

NOME_BUCKET = os.getenv("NOME_BUCKET")

if not NOME_BUCKET:
    raise ValueError("Variável NOME_BUCKET não configurada!")

s3 = boto3.client("s3")

SILVER = "bucket-silver/jira/chamados_jira.csv"
GOLD = "bucket-gold/jira/"

SILVER_DEMO = "bucket-silver/jira/dados_simulados.csv"

MODO_DEMO = True


def ler_silver():

    try:

        resposta = s3.get_object(
            Bucket=NOME_BUCKET,
            Key=SILVER
        )

        csv = resposta["Body"].read().decode("utf-8")

        df = pd.read_csv(
            StringIO(csv),
            sep=";",
            dtype={"mac": "string"}
        )

        return df

    except s3.exceptions.NoSuchKey:

        print("Nenhum dado real encontrado.")

        return pd.DataFrame()


def ler_simulados():

    try:

        resposta = s3.get_object(
            Bucket=NOME_BUCKET,
            Key=SILVER_DEMO
        )

        csv = resposta["Body"].read().decode("utf-8")

        df = pd.read_csv(
            StringIO(csv),
            sep=";",
            dtype={"mac": "string"}
        )

        return df

    except s3.exceptions.NoSuchKey:

        print("Nenhum dado simulado encontrado.")

        return pd.DataFrame()


def juntar_simulados(df_real):

    df_real = df_real.copy()

    df_real["origem"] = "Real"

    if not MODO_DEMO:
        return df_real

    df_simulado = ler_simulados()

    if df_simulado.empty:
        return df_real

    df = pd.concat(
        [df_real, df_simulado],
        ignore_index=True
    )

    return df


def buscar_contratos():

    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database="db_mint"
    )

    cursor = conexao.cursor(dictionary=True)

    cursor.execute("select equipamento.mac_address as mac, equipamento.fk_empresa as id_empresa, hospital.id as id_hospital, hospital.nome as hospital, sla_contrato.id as id_contrato, sla_contrato.valor_contrato, sla_contrato.data_inicio, sla_contrato.data_fim, sla_regra.tipo AS sla, sla_regra.limite, sla_regra.unidade, sla_regra.multa_quebra, sla_regra.multa_hora from equipamento join hospital on equipamento.fk_hospital = hospital.id join sla_contrato on sla_contrato.fk_hospital = hospital.id and sla_contrato.fk_empresa = equipamento.fk_empresa join sla_regra on sla_regra.fk_contrato = sla_contrato.id;")

    dados = cursor.fetchall()

    cursor.close()
    conexao.close()

    return pd.DataFrame(dados)


def cruzar_dados(chamados, contratos):

    chamados["mac"] = chamados["mac"].astype("string").str.strip().str.upper()
    contratos["mac"] = contratos["mac"].astype("string").str.strip().str.upper()

    chamados = chamados.dropna(subset=["mac"])
    contratos = contratos.dropna(subset=["mac"])

    df = chamados.merge(contratos, on="mac", how="inner")

    return df


def calcular_slas(df):

    df["data_abertura"] = pd.to_datetime(
        df["data_abertura"], format="mixed", utc=True
    )

    df["data_resolucao"] = pd.to_datetime(
        df["data_resolucao"], format="mixed", utc=True
    )

    df["data_inicio"] = pd.to_datetime(df["data_inicio"])
    df["data_fim"] = pd.to_datetime(df["data_fim"])

    abertura = df["data_abertura"].dt.tz_convert(
        "America/Sao_Paulo"
    ).dt.tz_localize(None).dt.normalize()

    df = df[
        (abertura >= df["data_inicio"]) &
        (abertura <= df["data_fim"])
    ].copy()

    # seleciona sla 4 - tewmpo total
    df = df[df["sla"] == "SLA 4"].copy()

    # data hora atual
    agora = pd.Timestamp.now(tz="UTC")

    # ve se foi resolvido
    df["resolvido"] = df["data_resolucao"].notna()

    # se nn tiver data resolucao poe de agr
    df["data_final"] = df["data_resolucao"].fillna(agora)

    # calcula tempo total
    df["tempo_realizado_min"] = (
        df["data_final"] - df["data_abertura"]
).dt.total_seconds() / 60

    df["limite"] = pd.to_numeric(df["limite"])

    df["limite_min"] = df["limite"]

    df.loc[df["unidade"] == "horas", "limite_min"] = (
        df["limite"] * 60
    )

    df["sla_quebrada"] = (
    df["resolvido"] &
    (df["tempo_realizado_min"] > df["limite_min"])
)

    df["situacao_sla"] = "Em andamento"

    df.loc[df["resolvido"] & ~df["sla_quebrada"], "situacao_sla"] = "Cumprida"

    df.loc[df["sla_quebrada"], "situacao_sla"] = "Quebrada"

    df["atraso_min"] = df["tempo_realizado_min"] - df["limite_min"]

    df.loc[df["atraso_min"] < 0, "atraso_min"] = 0

    df["atraso_horas"] = df["atraso_min"] / 60

    df["multa_quebra"] = pd.to_numeric(df["multa_quebra"])
    df["multa_hora"] = pd.to_numeric(df["multa_hora"]).fillna(0)

    # multa fixa
    df["valor_multa_fixa"] = 0.0

    df.loc[df["sla_quebrada"], "valor_multa_fixa"] = df["multa_quebra"]

# multa por atraso
    multas = []

    for index, linha in df.iterrows(): #percorre linha por linha do df

        if linha["sla_quebrada"] == True:
            multa = linha["atraso_horas"] * linha["multa_hora"]
        else:
            multa = 0

        multas.append(multa)

    df["valor_multa_atraso"] = multas


    # prejuízo total
    df["prejuizo"] = (
        df["valor_multa_fixa"] + df["valor_multa_atraso"]
        ).round(2)

    df["mes"] = df["data_abertura"].dt.tz_convert(
    "America/Sao_Paulo"
).dt.strftime("%Y-%m")

    return df


def gerar_kpis(df):

    prejuizo_total = df["prejuizo"].sum() #soma prejuizo total

    cumpridas = len(df[df["situacao_sla"] == "Cumprida"]) #quantas foram cumpridas

    quebradas = len(df[df["situacao_sla"] == "Quebrada"]) #quantas foram quebradas

    em_andamento = len(df[df["situacao_sla"] == "Em andamento"]) #quantas em andamento

    total_avaliadas = cumpridas + quebradas #total de chamados

    percentual = None

    if total_avaliadas > 0:
        percentual = (cumpridas / total_avaliadas) * 100 #pega % pra kpi

    sla_mais_afetada = None

    if quebradas > 0:
        sla_mais_afetada = df[df["sla_quebrada"]].groupby("sla")["prejuizo"].sum().idxmax()

    return {
        "prejuizo_total": round(float(prejuizo_total), 2),
        "slas_cumpridas": cumpridas,
        "slas_quebradas": quebradas,
        "slas_em_andamento": em_andamento,
        "percentual_cumprimento": round(percentual, 2) if percentual is not None else None,
        "sla_mais_afetada": sla_mais_afetada
    }


def gerar_historico(df):

    historico = df.groupby("mes")["prejuizo"].sum() #agrupa e soma os prejuizos do mes 

    historico = historico.reset_index() #add index 0 1 2 etc

    historico = historico.sort_values("mes") #ordena o mes do mais antigo ao mais novo
 
    historico["prejuizo"] = historico["prejuizo"].round(2) #arredonda o valor do prejuizo para duas casas

    return historico.to_dict(orient="records") #transf em lista de dicionario




def gerar_prejuizo_hospital(df):

    hospitais = df.groupby(["id_hospital", "hospital"])["prejuizo"].sum() #agrupa os hosp e soma preju de cada um

    hospitais = hospitais.reset_index() #add indice normal 0 1 2 etc

    hospitais = hospitais.sort_values("prejuizo", ascending=False) #ordena do maior para o menor preju

    hospitais["prejuizo"] = hospitais["prejuizo"].round(2) #arredonda 2 casas 

    return hospitais.to_dict(orient="records") 




def gerar_previsao(historico):

    historico = historico[-6:]

    if len(historico) < 3: # se nn tiver 3 meses pelo menos, não tem previsão
        return []

    df = pd.DataFrame(historico) # tranforma o historico em data frame 

    meses = pd.PeriodIndex(df["mes"], freq="M") #PeriodIndex  tranforma os textos em perodo de tempo req="M" fala q é meses 

    x = meses.asi8 - meses.asi8[0] #asi8 atribui um numero a cada mes ex 680 681, ai subtraio o primeiro numero pro index numero dele ser 0 1 etc

    y = df["prejuizo"].values #faz uma lista dos valores de prejuizo

    coeficientes = np.polyfit(x, y, 1) # np.polyfit() retorna uma lista com os dois coeficientes da regressão linear

    a = coeficientes[0]
    b = coeficientes[1]

    previsoes = [] # lista pra guardar meses futuros e os valor fut

    for i in range(1, 4): #vai de 1 a 3 (prox 3 meses)

        mes_futuro = meses[-1] + i #meses[-1] pega o ultimo item da lista e + i pega os prox 

        x_futuro = x[-1] + i #pega o n° do mes q vamos fzr a regressao

        prejuizo_previsto = a * x_futuro + b #faz o calculo da previsao de cada mes 

        if prejuizo_previsto < 0: #se for negativo vira 0
            prejuizo_previsto = 0

        previsoes.append({
            "mes": str(mes_futuro),
            "prejuizo": round(float(prejuizo_previsto), 2)
        }) # add na lista os meses da prev e o valor

    return previsoes



def gerar_divisao_slas(df):

    prejuizo_total = df["prejuizo"].sum() #soma todos os prejuizos 

    divisao = df.groupby("sla")["prejuizo"].sum() #agrupa por sla e soma o total de cada 

    divisao = divisao.to_frame() #tranform divisao em data frame

    divisao["ocorrencias"] = df.groupby("sla")["sla_quebrada"].sum() #add na coluna ocorrencia quantas vezes cada sla foi quebrada

    divisao = divisao.reset_index() #coloca o index normal do df 0 1 2 etc


    if prejuizo_total > 0: # se existe prejuizo
        divisao["percentual"] = (divisao["prejuizo"] / prejuizo_total) * 100 #pega a % dele do total
    else:
        divisao["percentual"] = 0

    divisao["percentual"] = divisao["percentual"].round(2) #arredonda o percentual pra 2 casas

    divisao["prejuizo"] = divisao["prejuizo"].round(2) #arredonda o valor do prejuizo pra 2 c asas

    return divisao.to_dict(orient="records")




def gerar_plano_acao(df):
    quebradas = df[df["sla_quebrada"] == True] #data frame so com sla quebrada
    if quebradas.empty:
        return ["Nenhuma quebra de SLA identificada."]

    hospitais = quebradas.groupby("hospital")["prejuizo"].sum() #agrupa hospital e soma prejuizo de cada um
    hospital_critico = hospitais.idxmax()#guarda o hospital mais critico

    equipamentos = quebradas.groupby("mac")["prejuizo"].sum() #agrupa os equipamentos
    equipamento_critico = equipamentos.idxmax() #ve o mais critico

    slas = quebradas.groupby("sla")["prejuizo"].sum()  #agrupa e soma preju
    sla_critica = slas.idxmax() # guarda a mais critica

    # mes com maior custo
    meses = quebradas.groupby("mes")["prejuizo"].sum()
    mes_critico = meses.idxmax()

    # diferencia a visao geral da individual
    if df["id_hospital"].nunique() == 1: #ve se do tem um id no df
        primeira_recomendacao = f"Investigar os custos registrados em {mes_critico}, período com maior impacto financeiro."
    else:
        primeira_recomendacao = f"Priorizar a análise do hospital {hospital_critico}, que apresenta o maior custo financeiro."

    plano = [
        primeira_recomendacao,
        f"Investigar o equipamento {equipamento_critico}, que apresenta o maior custo por descumprimentos.",
        f"Revisar os processos relacionados à {sla_critica}, que apresenta o maior impacto financeiro."
    ]

    return plano



def alimenta_dashboard(df):
    #chama todas as def
    kpis = gerar_kpis(df)
    historico = gerar_historico(df)
    previsao = gerar_previsao(historico)
    hospitais = gerar_prejuizo_hospital(df)
    divisao = gerar_divisao_slas(df)
    plano = gerar_plano_acao(df)



    dashboard = {
        "data_atualizacao": pd.Timestamp.now(tz="UTC").isoformat(), #data e hora que foi gerado
        "kpis": kpis,
        "historico_prejuizos": historico,
        "previsao_prejuizos": previsao,
        "prejuizo_por_hospital": hospitais,
        "divisao_slas": divisao,
        "plano_acao": plano
    }

    return dashboard


def gerar_ultimos_12_meses(df):

    mes_atual = pd.Timestamp.now(tz="America/Sao_Paulo") #pega data atual

    meses = pd.period_range(end=mes_atual, periods=12, freq="M") #gera sequencia dos ultimos 12 meses
    # end=mes_atual onde a sequencia termina | periods (12 meses) | freq=M de meses

    historico = []

    for mes in meses:

        dados_mes = df[df["mes"] == str(mes)] # filtra o dataframe para só o mes do for | str transforma o mes em texto

        custo = dados_mes["prejuizo"].sum() #soma os prejuizos desse mes

        historico.append({
            "mes": str(mes),
            "prejuizo": round(float(custo), 2)
        }) #add o mes e o custo desse mes em historico

    return historico


def gerar_dados_hospitais(df):

    hospitais = df["id_hospital"].unique() #pega os ids dos hospitais

    dados_hospitais = []

    for hospital in hospitais:

        dados = df[df["id_hospital"] == hospital] #filtra o df para so o hosp do for
        dashboard = alimenta_dashboard(dados) 
        dashboard["id_hospital"] = int(hospital)
        dashboard["hospital"] = dados["hospital"].iloc[0] #iloc[0] pega o valor da primeira posição da coluna.
        dashboard["ultimos_12_meses"] = gerar_ultimos_12_meses(dados)
        dados_hospitais.append(dashboard)

    return dados_hospitais



def transformar():

    chamados = ler_silver()
    contratos = buscar_contratos()

    if contratos.empty or chamados.empty:

        df = pd.DataFrame()

    else:

        df = cruzar_dados(chamados, contratos)

        df = calcular_slas(df)

    # junta os dados reais e simulados
    df = juntar_simulados(df)

    if df.empty:
        print("nenhum chamado para tratar")
        return

    df["id_empresa"] = df["id_empresa"].astype(int)

    empresas = df["id_empresa"].unique() #retorna os ids das empresas dos chamados

    #pega a data e hora atual
    agora = pd.Timestamp.now(tz="America/Sao_Paulo")
    horario = agora.strftime("%Y-%m-%d_%H-%M-%S")

    for empresa in empresas: #varre empresa por empresa

        dados_empresa = df[df["id_empresa"] == empresa]

        dashboard = alimenta_dashboard(dados_empresa)

        dashboard["dados_hospitais"] = gerar_dados_hospitais(dados_empresa)

        # identifica os dados reais e simulados
        reais = dados_empresa[
            dados_empresa["origem"] == "Real"
        ]

        simulados = dados_empresa[
            dados_empresa["origem"] == "Simulado"
        ]

        dashboard["dados_simulados"] = not simulados.empty

        dashboard["origem_dados"] = {
            "registros_reais": len(reais),
            "registros_simulados": len(simulados),
            "custo_real": round(float(reais["prejuizo"].sum()), 2),
            "custo_simulado": round(float(simulados["prejuizo"].sum()), 2)
        }

        arquivo_json = json.dumps( #tranforma em json
            dashboard,
            indent=4,
            ensure_ascii=False,
            allow_nan=False
        )

        caminho = GOLD + f"empresa_{empresa}/dashboard_sla.json"

        s3.put_object(
            Bucket=NOME_BUCKET,
            Key=caminho,
            Body=arquivo_json.encode("utf-8"),
            ContentType="application/json"
        )

        #cria o caminho do arquivo historico
        if dashboard["dados_simulados"]:

            caminho_historico = GOLD + f"empresa_{empresa}/historico_demo/{horario}.json"

        else:

            caminho_historico = GOLD + f"empresa_{empresa}/historico/{horario}.json"

        #salva o arquivo historico no S3
        s3.put_object(
            Bucket=NOME_BUCKET,
            Key=caminho_historico,
            Body=arquivo_json.encode("utf-8"),
            ContentType="application/json"
        )

        print(f"gold da empresa {empresa} gerada")
        print("Registros reais:", len(reais))
        print("Registros simulados:", len(simulados))
        print("Custo total:", dashboard["kpis"]["prejuizo_total"])


def lambda_handler(event, context):

    transformar()

    return {
        "statusCode": 200,
        "body": "Gold atualizada!"
    }






