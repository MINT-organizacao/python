import pandas as pd
import numpy as np #Calcular a previsão por regressão linear
import json
import boto3
import os
import mysql.connector

from io import StringIO #ler CSV sem precisar baixá-lo na máquina


NOME_BUCKET = os.environ["NOME_BUCKET"]

s3 = boto3.client("s3")

SILVER = "bucket-silver/jira/chamados_jira.csv"
GOLD = "bucket-gold/jira/dashboard-gestor/empresa_{id_empresa}.json"

SILVER_DEMO = "bucket-silver/jira/dados_simulados.csv"

MODO_DEMO = os.environ.get("MODO_DEMO", "true").lower() == "true"

# Abreviações dos meses, usadas no gráfico de Evolução da Operação
NOMES_MES = ["Jan", "Fev", "Mar", "Abr", "Mai", "Jun",
             "Jul", "Ago", "Set", "Out", "Nov", "Dez"]

# colunas do df de chamados já cruzado (usado quando não há nenhum chamado)
COLUNAS = ["mac", "id_empresa", "id_hospital", "hospital",
           "data_abertura", "tempo_resolucao_min", "mes", "semana"]


# FUNÇÕES AUXILIARES
# ------------------

def calcular_media(serie):

    resolvidos = serie.dropna() # só entra na média quem tem tempo de resolução

    return int(round(resolvidos.mean())) if not resolvidos.empty else 0


def abreviar_rotulo_mes(mes):

    periodo = pd.Period(mes, freq="M") # "2026-11" vira periodo

    return NOMES_MES[periodo.month - 1] + "/" + str(periodo.year) # "Nov/2026"


# EXTRAIR - Silver (S3) e MySQL
# -----------------------------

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


def preparar_simulados_para_gold(df_simulado):
    """Deixa o simulado no mesmo formato do df real já calculado.

    O CSV simulado tem várias linhas por ocorrência (uma por SLA). A linha
    'SLA 4' é o ciclo completo (abertura -> conclusão), ou seja, um chamado.
    """

    if df_simulado.empty:
        return df_simulado

    chamados = df_simulado[df_simulado["sla"] == "SLA 4"].copy()

    chamados = chamados.rename(columns={
        "data_abertura_teste": "data_abertura",
        "tempo_teste_min": "tempo_resolucao_min"
    })

    chamados["data_abertura"] = pd.to_datetime(
        chamados["data_abertura"], format="mixed", utc=True, errors="coerce"
    )

    abertura = chamados["data_abertura"].dt.tz_convert("America/Sao_Paulo")

    chamados["mes"] = abertura.dt.strftime("%Y-%m")

    chamados["dia"] = abertura.dt.day

    chamados["semana"] = (abertura.dt.day - 1) // 7 + 1

    # "Em andamento" é chamado aberto: não entra na média de MTTR
    chamados.loc[
        chamados["situacao_sla"] == "Em andamento",
        "tempo_resolucao_min"
    ] = pd.NA

    return chamados[[
        "mac", "id_empresa", "id_hospital", "hospital",
        "data_abertura", "tempo_resolucao_min", "mes", "dia", "semana", "origem"
    ]]


def juntar_simulados(df_real):
    # Junta o df real já calculado com os simulados

    df_real = df_real.copy()

    df_real["origem"] = "Real"

    if not MODO_DEMO:
        return df_real

    df_simulado = preparar_simulados_para_gold(ler_simulados())

    if df_simulado.empty:
        return df_real

    return pd.concat([df_real, df_simulado], ignore_index=True)


def buscar_dados_banco():

    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT", "3306")),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE", "db_mint"),
        use_pure=True,
        connection_timeout=10
    )

    cursor = conexao.cursor(dictionary=True)

    # equipamentos: relaciona o MAC com a empresa e o hospital
    cursor.execute("select equipamento.mac_address as mac, equipamento.fk_empresa as id_empresa, hospital.id as id_hospital, hospital.nome as hospital from equipamento join hospital on equipamento.fk_hospital = hospital.id;")

    equipamentos = pd.DataFrame(cursor.fetchall())

    # regras: meta de MTTR (minutos) e limite mensal de alertas de cada contrato
    cursor.execute("select sla_contrato.fk_empresa as id_empresa, sla_contrato.fk_hospital as id_hospital, sla_regra.tipo, sla_regra.limite from sla_regra join sla_contrato on sla_contrato.id = sla_regra.fk_contrato where sla_regra.tipo in ('MTTR', 'LIMITE_ALERTAS');")

    regras = pd.DataFrame(cursor.fetchall())

    cursor.close()
    conexao.close()

    if not regras.empty:
        regras["limite"] = pd.to_numeric(regras["limite"])

    return equipamentos, regras


# TRANSFORMAR - cruzar e calcular
# -------------------------------

def cruzar_dados(chamados, equipamentos):

    chamados["mac"] = chamados["mac"].astype("string").str.strip().str.upper()
    equipamentos["mac"] = equipamentos["mac"].astype("string").str.strip().str.upper()

    chamados = chamados.dropna(subset=["mac"])
    equipamentos = equipamentos.dropna(subset=["mac"])

    df = chamados.merge(equipamentos, on="mac", how="inner")

    return df


def calcular_tempos(df):

    df["data_abertura"] = pd.to_datetime(
        df["data_abertura"], format="mixed", utc=True, errors="coerce"
    )

    df = df.dropna(subset=["data_abertura"]).copy()

    abertura = df["data_abertura"].dt.tz_convert("America/Sao_Paulo")

    df["mes"] = abertura.dt.strftime("%Y-%m")

    df["dia"] = abertura.dt.day

    # dia 1-7 = semana 1, 8-14 = semana 2, etc.
    df["semana"] = (abertura.dt.day - 1) // 7 + 1

    # a Silver já calculou: tempo_resolucao_min = resolucao - abertura
    # se estiver vazio, o chamado não foi resolvido
    df["tempo_resolucao_min"] = pd.to_numeric(
        df["tempo_resolucao_min"], errors="coerce"
    ).round()

    return df


# CARDS - cada função monta uma parte do JSON
# -------------------------------------------

def gerar_hospitais(df, hospitais, mes_fechado, mes_base):

    # compara os dois últimos meses fechados (ex.: Nov e Out)
    atual = df[df["mes"] == mes_fechado]

    anterior = df[df["mes"] == mes_base]

    lista = []

    for _, hospital in hospitais.iterrows(): #percorre hospital por hospital

        dados_atual = atual[atual["id_hospital"] == hospital["id_hospital"]]

        dados_anterior = anterior[anterior["id_hospital"] == hospital["id_hospital"]]

        lista.append({
            "id": int(hospital["id_hospital"]),
            "nome": hospital["hospital"],
            "ocorrencias": len(dados_atual),
            "mttrMin": calcular_media(dados_atual["tempo_resolucao_min"]),
            "variacao": len(dados_atual) - len(dados_anterior) #diferença absoluta
        })

    return lista


def gerar_kpis(df, mes_atual, meta_sla_min, dia_corte, mes_atual_parcial):

    periodo = pd.Period(mes_atual, freq="M")

    mes_fechado = str(periodo - 1) # último mês completo (ex.: Nov)
    mes_base = str(periodo - 2)    # mês anterior ao fechado (ex.: Out)

    atual = df[df["mes"] == mes_fechado]

    anterior = df[df["mes"] == mes_base]

    mttr_atual = calcular_media(atual["tempo_resolucao_min"])

    mttr_anterior = calcular_media(anterior["tempo_resolucao_min"])

    variacao_ocorrencias = len(atual) - len(anterior)

    variacao_mttr = mttr_atual - mttr_anterior

    if variacao_ocorrencias > 0:
        variacao_ocorrencias_texto = f"subiu {variacao_ocorrencias}"
    elif variacao_ocorrencias < 0:
        variacao_ocorrencias_texto = f"caiu {abs(variacao_ocorrencias)}"
    else:
        variacao_ocorrencias_texto = "estável"

    if variacao_mttr > 0:
        variacao_mttr_texto = f"subiu {variacao_mttr} min"
    elif variacao_mttr < 0:
        variacao_mttr_texto = f"caiu {abs(variacao_mttr)} min"
    else:
        variacao_mttr_texto = "estável"

    # hospital destaque do último mês fechado: mais ocorrências e maior MTTR
    hospital_ocorrencia, total_ocorrencia = "", -1

    hospital_mttr, minutos_mttr = "", -1

    if not atual.empty:

        por_hospital = atual.groupby("hospital").agg(
            total=("mac", "size"), #quantos chamados
            mttr=("tempo_resolucao_min", "mean") #média só dos resolvidos
        )

        por_hospital["mttr"] = por_hospital["mttr"].round()

        hospital_ocorrencia = por_hospital["total"].idxmax()
        total_ocorrencia = int(por_hospital["total"].max())

        # só considera hospital que teve chamado resolvido
        if por_hospital["mttr"].notna().any():
            hospital_mttr = por_hospital["mttr"].idxmax()
            minutos_mttr = int(por_hospital["mttr"].max())

    return {
        "metaSlaMin": meta_sla_min,
        "mesReferencia": mes_fechado,
        "totalOcorrencias": len(atual),
        "variacaoOcorrencias": variacao_ocorrencias,
        "variacaoOcorrenciasTexto": variacao_ocorrencias_texto,
        "mttrMin": mttr_atual,
        "variacaoMttr": variacao_mttr,
        "variacaoMttrTexto": variacao_mttr_texto,
        "mesAtualParcial": mes_atual_parcial,
        "diaCorte": dia_corte,
        "hospitalMaiorOcorrencia": hospital_ocorrencia,
        "hospitalMaiorOcorrenciaTotal": total_ocorrencia,
        "hospitalMaiorMttr": hospital_mttr,
        "hospitalMaiorMttrMin": minutos_mttr
    }


def gerar_periodos(df, meses_grafico, mes_atual, meta_sla_min):

    atual = df[df["mes"] == mes_atual] # a visão semanal é só do mês atual

    # cada visão é uma lista de (rótulo, chamados daquele período)
    visoes = {
        "Mensal": [(abreviar_rotulo_mes(mes), df[df["mes"] == mes]) for mes in meses_grafico],
        "Semanal": [(f"Sem. {semana}", atual[atual["semana"] == semana]) for semana in range(1, 5)]
    }

    periodos = {}

    for nome, grupos in visoes.items():

        periodos[nome] = {
            "labels": [rotulo for rotulo, _ in grupos],
            "ocorrencias": [len(dados) for _, dados in grupos],
            "mttr": [calcular_media(dados["tempo_resolucao_min"]) for _, dados in grupos],
            "metaSla": [meta_sla_min] * len(grupos) # a meta é a mesma em todo período
        }

    return periodos


def gerar_regressao(df, hospitais, meses_base):

    regressao = {}

    for id_hospital in hospitais["id_hospital"]:

        dados_hospital = df[df["id_hospital"] == id_hospital]

        if dados_hospital.empty: # hospital sem chamado não tem regressão
            continue

        # pontos reais: quantos chamados em cada um dos meses fechados
        contagens = dados_hospital["mes"].value_counts()

        y = [int(contagens.get(mes, 0)) for mes in meses_base]

        x = range(len(y))

        # ajusta uma reta (y = a * x + b) pelos pontos
        a, b = np.polyfit(x, y, 1)

        # valor da reta em cada mês real (não pode ser negativo)
        tendencia = []
        for i in x:
            valor = round(float(a * i + b), 1)
            tendencia.append(valor if valor > 0 else 0)

        # previsão do fim do mês atual
        valor = round(float(a * len(y) + b), 1)
        previsto = valor if valor > 0 else 0

        regressao[str(int(id_hospital))] = {
            "dadosReais": y + [None], # None no mês previsto p/ o gráfico não ligar
            "linhaHistorico": tendencia + [None],
            "linhaPredicao": [None] * (len(y) - 1) + [tendencia[-1], previsto] # começa no último mês real p/ emendar
        }

    return regressao


def alimenta_dashboard(df, hospitais, meta_sla_min):

    # mês mais recente dos chamados (se não houver nenhum, usa o mês atual)
    if df.empty:
        mes_atual = pd.Timestamp.now(tz="America/Sao_Paulo").strftime("%Y-%m")
    else:
        mes_atual = df["mes"].max()

    periodo = pd.Period(mes_atual, freq="M")

    meses_grafico = [str(mes) for mes in pd.period_range(end=periodo, periods=3, freq="M")] #mês atual + 2 anteriores

    mes_fechado = str(periodo - 1) # último mês completo

    mes_base = str(periodo - 2)    # mês anterior ao fechado

    # corte = dia de hoje quando o mês atual é o mês corrente;
    # se o dado for mais antigo, usa o último dia encontrado
    hoje = pd.Timestamp.now(tz="America/Sao_Paulo")
    chamados_atuais = df[df["mes"] == mes_atual]
    if mes_atual == hoje.strftime("%Y-%m"):
        dia_corte = hoje.day
    else:
        dia_corte = int(chamados_atuais["dia"].max()) if not chamados_atuais.empty else 0

    mes_atual_parcial = dia_corte < periodo.days_in_month

    # texto do badge: só a comparação dos meses fechados
    comparacao = abreviar_rotulo_mes(mes_base) + " e " + abreviar_rotulo_mes(mes_fechado)

    #chama todas as def
    dashboard = {
        "hospitais": gerar_hospitais(df, hospitais, mes_fechado, mes_base),
        "resumo": gerar_kpis(df, mes_atual, meta_sla_min,
                             dia_corte, mes_atual_parcial),
        "periodos": gerar_periodos(df, meses_grafico, mes_atual, meta_sla_min),
        "regressao": gerar_regressao(df, hospitais, [mes_base, mes_fechado]),
        # 2 meses fechados + 1 mês previsto (fim do mês atual)
        "labelsRegressao": [
            abreviar_rotulo_mes(mes_base),
            abreviar_rotulo_mes(mes_fechado),
            abreviar_rotulo_mes(mes_atual) + " (Prev.)"
        ],
        # texto do badge de comparação no topo da tela
        "comparacao": comparacao
    }

    return dashboard


# CARREGAR - orquestra tudo e grava no S3
# ---------------------------------------

def transformar():

    chamados = ler_silver()
    equipamentos, regras = buscar_dados_banco()

    if equipamentos.empty:

        print("nenhum equipamento cadastrado")
        return {"status": "sem equipamentos"}

    equipamentos["id_empresa"] = equipamentos["id_empresa"].astype(int)
    equipamentos["id_hospital"] = equipamentos["id_hospital"].astype(int)

    if chamados.empty:

        df = pd.DataFrame(columns=COLUNAS)

    else:

        df = cruzar_dados(chamados, equipamentos)

        df = calcular_tempos(df)

    # junta os dados reais e simulados
    df = juntar_simulados(df)

    if df.empty:
        print("nenhum chamado para tratar")
        return {"status": "sem chamados"}

    df["id_empresa"] = df["id_empresa"].astype(int)
    df["id_hospital"] = df["id_hospital"].astype(int)

    print("Chamados vinculados:", len(df))

    # hospitais de cada empresa (tem equipamento cadastrado, mesmo sem chamado)
    hospitais_todos = pd.concat([
        equipamentos[["id_empresa", "id_hospital", "hospital"]],
        df[["id_empresa", "id_hospital", "hospital"]]
    ]).drop_duplicates()

    geradas = []
    erros = []

    for empresa in hospitais_todos["id_empresa"].unique(): #varre empresa por empresa

        try:

            dados_empresa = df[df["id_empresa"] == empresa]

            hospitais = hospitais_todos[hospitais_todos["id_empresa"] == empresa]
            hospitais = hospitais[["id_hospital", "hospital"]].drop_duplicates(subset="id_hospital")
            hospitais = hospitais.sort_values("hospital") #ordena por nome

            # se o banco não trouxer regra de MTTR, usa o padrão de 90 min
            meta_sla_min = 90

            if not regras.empty:

                regras_empresa = regras[regras["id_empresa"] == empresa]

                mttr = regras_empresa[regras_empresa["tipo"] == "MTTR"]["limite"]

                if not mttr.empty:
                    meta_sla_min = float(mttr.iloc[0])

            dashboard = alimenta_dashboard(dados_empresa, hospitais, meta_sla_min)

            arquivo_json = json.dumps( #tranforma em json
                dashboard,
                ensure_ascii=False,
                allow_nan=False
            )

            caminho = GOLD.format(id_empresa=int(empresa))

            s3.put_object(
                Bucket=NOME_BUCKET,
                Key=caminho,
                Body=arquivo_json.encode("utf-8"),
                ContentType="application/json"
            )

            print("gold da empresa", empresa, "gerada:", caminho)

            geradas.append(caminho)

        except Exception as erro:
            # se uma empresa falhar, as outras continuam
            print(f"Erro na empresa {empresa}: {erro}")
            erros.append(int(empresa))

    return {"status": "ok", "gold_geradas": geradas, "empresas_com_erro": erros}


def lambda_handler(event, context):

    try:
        resultado = transformar()

        return {
            "statusCode": 200,
            "body": json.dumps(resultado, ensure_ascii=False)
        }

    except Exception as erro:
        print(f"Erro na ETL: {erro}")
        raise