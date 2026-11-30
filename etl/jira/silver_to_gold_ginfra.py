# ==================================================================================================
# SILVER TO GOLD - DASHBOARD DO GESTOR(A)
# --------------------------------------------------------------------------------------------------
# Objetivo: ler os chamados já tratados na camada Silver, cruzar com o
# MySQL e gerar um JSON por empresa no S3 (camada Gold).
# Esse JSON é lido depois pela dashboard. Os TEXTOS (descrição de cada coisa) da tela ficam no front.
# ===================================================================================================

import os                    # lê as variáveis de ambiente (.env)
import csv                   # lê o CSV do Silver
import json                  # transforma o dicionário final em JSON
import math                  # para funções de arredondamento e divisão
import numpy as np           # calcula a regressãoo linear
import boto3                 # cliente da AWS para acessar o S3
import mysql.connector       # conexao com o MySQL

from io import StringIO                  # transforma o texto do CSV em algo legível pelo csv
from datetime import datetime, timezone  # data atual em UTC
from pathlib import Path                 # monta o caminho do arquivo .env
from dotenv import load_dotenv           # carrega as variáveis do .env

# BASE = pasta raiz do repositório Python 
BASE = Path(__file__).resolve().parents[2]

# Carrega o .env da raiz 
load_dotenv(BASE / ".env")

# Nome do bucket S3 onde estão Bronze, Silver e Gold
NOME_BUCKET = os.getenv("NOME_BUCKET")

# Caminho do CSV da Silver (ja com MAC normalizado e tempo de resolucao)
# SILVER_KEY permite alternar entre a Silver real e a simulacao sem mexer no codigo
SILVER = os.getenv("SILVER_KEY", "bucket-silver/jira/chamados_jira.csv")

# Caminho do JSON final; {id_empresa} e preenchido com o id de cada empresa
GOLD = "bucket-gold/jira/dashboard-gestor/empresa_{id_empresa}.json"

# Cria o cliente S3 uma única vez
s3 = boto3.client("s3")

# Abreviações dos meses, usadas nos rotúlos do gráfico de Evolução da Operação
NOMES_MES = [
    "Jan", "Fev", "Mar", "Abr", "Mai", "Jun",
    "Jul", "Ago", "Set", "Out", "Nov", "Dez"
]


# -----------------------------------------------------------------------------
# FUNÇÕES AUXILIARES 
# -----------------------------------------------------------------------------

def arredondar(valor):
    # O math.floor arredonda  números quebrados para cima
    return math.floor(valor + 0.5)


def arredondar_um(valor):
    # Arredonda com uma casa decimal (ex.: 1,84 -> 1,8)
    return math.floor(valor * 10 + 0.5) / 10


def media(soma, quantidade):
    # Evita divisao por zero quando nao ha chamados resolvidos
    if quantidade == 0:
        return 0
    # Divide e arredonda como o JavaScript
    return arredondar(soma / quantidade)


def obter_mes(data):
    # "2026-11-20T10:00:00Z" -> "2026-11" (os 7 primeiros caracteres)
    return (data or "")[:7]


def obter_semana(data):
    # "2026-11-20T10:00:00Z" -> pega só o dia: "20"
    dia = (data or "")[8:10]
    # Se nao der para converter, retorna 0
    if not dia.isdigit():
        return 0
    # Dia 1-7 = semana 1, dia 8-14 = semana 2, etc.
    return math.floor((int(dia) - 1) / 7) + 1


def minutos_resolucao(linha):
    # A Silver ja calculou: tempo_resolucao_min = resolucao - abertura
    valor = str(linha.get("tempo_resolucao_min") or "").strip()
    # Se estiver vazio, o chamado nao foi resolvido
    if not valor:
        return None
    try:
        # Converte para numero e arredonda
        return arredondar(float(valor))
    except ValueError:
        # Valor inválido tambem conta como "sem resolução"
        return None


def mes_anterior(chave):
    # Recebe "2026-01" e devolve "2025-12"
    partes = chave.split("-")            # separa ano e mês
    ano, mes = int(partes[0]), int(partes[1])
    if mes == 1:                          # janeiro volta para dezembro do ano anterior
        ano -= 1
        mes = 12
    else:                                 # qualquer outro mês so volta um
        mes -= 1
    return f"{ano}-{mes:02d}"             # mês sempre com dois dígitos


def mes_seguinte(chave):
    # Recebe "2026-12" e devolve "2027-01" (usado no gráfico de regressão para o mês previsto)
    partes = chave.split("-")
    ano, mes = int(partes[0]), int(partes[1])
    if mes == 12:                         # dezembro vira janeiro do ano seguinte
        ano += 1
        mes = 1
    else:
        mes += 1
    return f"{ano}-{mes:02d}"


def rotulo_mes(chave):
    # "2026-11" -> "Nov/2026" Usado nos gráficos de Evolução da Operação e Regressão
    partes = chave.split("-")
    return NOMES_MES[int(partes[1]) - 1] + "/" + partes[0]


def ultimos_meses(chave_final, quantidade): 
    # Devolve os ultimos 3 meses terminando em chave_final, em ordem crescente (perfeito para o gráfico de Evolução da Operação)
    lista = []
    atual = chave_final
    for _ in range(quantidade):           # volta um mês de cada vez
        lista.append(atual)
        atual = mes_anterior(atual)
    lista.reverse()                       # inverte para ficar do mês mais antigo ao mais novo
    return lista


def novo_registro(id_hospital=None, nome=None):
    # Estrutura basica de contagem usada em todos os dicionários
    return {
        "id": id_hospital,                # id do hospital
        "nome": nome,                     # nome do hospital
        "total": 0,                       # quantidade de ocorrências
        "soma": 0,                        # soma dos minutos de resolução
        # soma + resolvidos são utilizados para calcular o MTTR
        "resolvidos": 0                   # quantos tinham data de resolução
    }


def acumular(destino, chave, minutos, id_hospital=None, nome=None):
    # Soma um chamado em um dos dicionários de agregação
    if chave not in destino:              # se a chave ainda não existe, cria
        destino[chave] = novo_registro(id_hospital, nome)
    registro = destino[chave]
    registro["total"] += 1                # conta o chamado
    if minutos is not None:               # só entra na soma se tiver resolução
        registro["soma"] += minutos
        registro["resolvidos"] += 1


# -----------------------------------------------------------------------------
# LEITURAS - Silver (S3) e MySQL
# -----------------------------------------------------------------------------

def ler_silver():
    # Busca o CSV da Silver direto no S3
    resposta = s3.get_object(Bucket=NOME_BUCKET, Key=SILVER)
    # Converte os bytes baixados para texto
    conteudo = resposta["Body"].read().decode("utf-8")
    # Lê o texto como CSV separado por ";" e devolve uma lista de dicionários
    return list(csv.DictReader(StringIO(conteudo), delimiter=";"))


def conectar_banco():
    # Abre uma conexão com o MySQL usando as credenciais do .env
    return mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT", "3306")),   # se não tiver porta, usa 3306
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE", "db_mint")
    )


def buscar_dados_banco(id_empresa):
    # Busca no MySQL tudo que não está na Silver: terminais, hospitais e regras de SLA
    conexao = conectar_banco()
    try:
        # cursor com resultado em dicionário (acessa por nome de coluna)
        cursor = conexao.cursor(dictionary=True)

        # 1) MAC -> relaciona o MAC do terminal com o hospital cadastrado
        cursor.execute("""
            SELECT e.mac_address AS mac,
                   e.fk_hospital AS id_hospital,
                   h.nome AS nome_hospital
            FROM equipamento e
            INNER JOIN hospital h ON h.id = e.fk_hospital
            WHERE e.fk_empresa = %s
        """, (id_empresa,))
        maquinas = cursor.fetchall()

        # 2) Hospitais da empresa que tem terminal cadastrado
        cursor.execute("""
            SELECT DISTINCT h.id, h.nome
            FROM hospital h
            INNER JOIN equipamento e ON e.fk_hospital = h.id
            WHERE e.fk_empresa = %s
            ORDER BY h.nome
        """, (id_empresa,))
        hospitais = cursor.fetchall()

        # 3) Meta de MTTR em minutos (sla_regra.tipo = 'MTTR')
        cursor.execute("""
            SELECT sr.limite
            FROM sla_regra sr
            INNER JOIN sla_contrato sc ON sc.id = sr.fk_contrato
            WHERE sc.fk_empresa = %s AND sr.tipo = 'MTTR'
        """, (id_empresa,))
        resultado_sla = cursor.fetchall()

        # 4) Limite mensal de alertas (soma dos contratos dos hospitais monitorados).
        # Hospital sem equipamento não gera chamado, por isso não entra no teto.
        cursor.execute("""
            SELECT sr.limite
            FROM sla_regra sr
            INNER JOIN sla_contrato sc ON sc.id = sr.fk_contrato
            WHERE sc.fk_empresa = %s AND sr.tipo = 'LIMITE_ALERTAS'
              AND EXISTS (
                  SELECT 1 FROM equipamento e
                  WHERE e.fk_hospital = sc.fk_hospital
                    AND e.fk_empresa = sc.fk_empresa
              )
        """, (id_empresa,))
        resultado_limite = cursor.fetchall()

        cursor.close()                    # fecha a busca
    finally:
        # Mesmo se der erro, a conexao e fechada
        conexao.close()

    # Se o banco não trouxer regra de SLA, usa os padrões de: 90 min e 10 alertas p/hospital
    meta_sla_min = float(resultado_sla[0]["limite"]) if resultado_sla else 90
    # Cada hospital tem seu limite; o teto da empresa e a soma deles (3 x 10 = 30)
    limite_alertas = (
        sum(float(regra["limite"]) for regra in resultado_limite)
        if resultado_limite else 10
    )

    # Devolve tudo em um único dicionário
    return {
        "maquinas": maquinas,
        "hospitais": hospitais,
        "meta_sla_min": meta_sla_min,
        "limite_alertas": limite_alertas
    }


def listar_empresas():
    # Descobre quais empresas tem equipamento, para gerar um JSON para cada uma
    conexao = conectar_banco()
    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute("SELECT DISTINCT fk_empresa FROM equipamento ORDER BY fk_empresa")
        # Transforma a lista de dicionários em uma lista so de ids
        empresas = [linha["fk_empresa"] for linha in cursor.fetchall()]
        cursor.close()
        return empresas
    finally:
        conexao.close()


# -----------------------------------------------------------------------------
# AGREGAÇÃO - estado único compartilhado por todos os cards da dashboard
# -----------------------------------------------------------------------------

def construir_indice_mac(maquinas):
    """Dicionário MAC -> terminal (o Silver já entrega MAC padronizado)."""
    indice = {}
    for maquina in maquinas:
        # Deixa o MAC em maiúsculas e sem espaçoss para bater com o do Silver
        mac = str(maquina["mac"] or "").strip().upper()
        if mac:                           # ignora MAC vazio
            indice[mac] = maquina
    return indice


def preparar_dicionarios(hospitais):
    """Pré-carrega os hospitais da empresa em todos os niveis de agregacao."""
    por_mes = {}                          # contagem por mes
    por_semana = {}                       # contagem por semana (1 a 4)
    por_hospital = {}                     # contagem por hospital em todo o período
    por_hospital_atual = {}               # contagem por hospital no mês atual
    por_hospital_anterior = {}            # contagem por hospital no mês anterior

    for hospital in hospitais:
        chave = str(hospital["id"])
        # O mesmo hospital entra nos três dicionários, ja com total zerado
        for destino in (por_hospital, por_hospital_atual, por_hospital_anterior):
            destino[chave] = novo_registro(hospital["id"], hospital["nome"])

    return por_mes, por_semana, por_hospital, por_hospital_atual, por_hospital_anterior


def acumular_geral(chamados, maquinas_por_mac, por_mes, por_semana, por_hospital):
    """Primeira passada: totais por mês, semana e hospital."""
    meses_encontrados = []                # meses que apareceram nos chamados
    mes_maximo = ""                       # o maior mês encontrado até agora com chamados
    total_atual_vinculado = 0             # total de chamados com MAC conhecido
    por_hospital_mes = {}                 # contagem por hospital e por mẽs

    for chamado in chamados:
        # Só conta chamados cujo MAC existe no terminal da empresa
        maquina = maquinas_por_mac.get(str(chamado.get("mac") or "").strip().upper())
        if not maquina:
            continue                      # MAC desconhecido: pula

        mes = obter_mes(chamado.get("data_abertura"))
        semana = obter_semana(chamado.get("data_abertura"))
        minutos = minutos_resolucao(chamado)   # None se o chamado não foi resolvido

        if mes not in meses_encontrados:
            meses_encontrados.append(mes)
        if mes > mes_maximo:
            mes_maximo = mes

        acumular(por_mes, mes, minutos)         # soma no mês
        acumular(por_semana, str(semana), minutos)  # soma na semana

        chave_hospital = str(maquina["id_hospital"])
        # Conta se o mês é o maior visto até aqui
        if mes == mes_maximo:
            total_atual_vinculado += 1
        acumular(
            por_hospital,
            chave_hospital,
            minutos,
            maquina["id_hospital"],
            maquina["nome_hospital"]
        )

        # Contagem simples por hospital e mẽs, usada pela regressão
        if chave_hospital not in por_hospital_mes:
            por_hospital_mes[chave_hospital] = {}
        if mes not in por_hospital_mes[chave_hospital]:
            por_hospital_mes[chave_hospital][mes] = 0
        por_hospital_mes[chave_hospital][mes] += 1

    meses_encontrados.sort()              # ordem crescente
    # Usa o último mês encontrado; se não houver nenhum, usa o mês atual
    mes_atual = (
        meses_encontrados[-1]
        if meses_encontrados
        else datetime.now(timezone.utc).strftime("%Y-%m")
    )
    return mes_atual, total_atual_vinculado, por_hospital_mes


def acumular_hospitais(chamados, maquinas_por_mac, mes_atual_grafico, mes_anterior_calculo,
                       por_hospital_atual, por_hospital_anterior):
    """Segunda passada: comparação do mês atual com o anterior por hospital."""
    for chamado in chamados:
        mes = obter_mes(chamado.get("data_abertura"))
        # Só interessa o mês atual e o anterior
        if mes != mes_atual_grafico and mes != mes_anterior_calculo:
            continue

        maquina = maquinas_por_mac.get(str(chamado.get("mac") or "").strip().upper())
        if not maquina:
            continue                      # MAC desconhecido: pula

        # Escolhe em qual dicionário vai somar
        destino = por_hospital_atual if mes == mes_atual_grafico else por_hospital_anterior
        chave = str(maquina["id_hospital"])
        acumular(
            destino,
            chave,
            minutos_resolucao(chamado),
            maquina["id_hospital"],
            maquina["nome_hospital"]
        )


def calcular_destaques(por_hospital_atual):
    """Hospital com mais ocorrẽncias e com maior MTTR no mês atual."""
    maior_ocorrencia = {"nome": "", "total": -1}
    maior_mttr = {"nome": "", "minutos": -1}

    for dados in por_hospital_atual.values():
        mttr_hospital = media(dados["soma"], dados["resolvidos"])
        if dados["total"] == 0:
            continue                      # hospital sem chamados não compete

        if dados["total"] > maior_ocorrencia["total"]:
            maior_ocorrencia = {"nome": dados["nome"], "total": dados["total"]}
        # Só considera MTTR de hospital que teve chamado resolvido
        if dados["resolvidos"] > 0 and mttr_hospital > maior_mttr["minutos"]:
            maior_mttr = {"nome": dados["nome"], "minutos": mttr_hospital}

    return maior_ocorrencia, maior_mttr


def agregar(chamados, maquinas, hospitais):
    """Estado único compartilhado pelos cards."""
    # 1) indice MAC -> terminal
    maquinas_por_mac = construir_indice_mac(maquinas)
    # 2) dicionários de contagem já com os hospitais da empresa
    por_mes, por_semana, por_hospital, por_hospital_atual, por_hospital_anterior = (
        preparar_dicionarios(hospitais)
    )

    # 3) primeira passada pelos chamados
    mes_atual, total_atual_vinculado, por_hospital_mes = acumular_geral(
        chamados, maquinas_por_mac, por_mes, por_semana, por_hospital
    )
    # 4) define os 3 meses do gráfico e o mês anterior ao atual
    meses_grafico = ultimos_meses(mes_atual, 3)
    mes_atual_grafico = meses_grafico[2]
    mes_anterior_calculo = mes_anterior(mes_atual_grafico)

    # 5) segunda passada: hospital atual x anterior
    acumular_hospitais(
        chamados,
        maquinas_por_mac,
        mes_atual_grafico,
        mes_anterior_calculo,
        por_hospital_atual,
        por_hospital_anterior
    )

    # 6) MTTR do mês atual e do anterior (média dos minutos resolvidos)
    dados_atual = por_mes.get(mes_atual_grafico, novo_registro())
    dados_anterior = por_mes.get(mes_anterior_calculo, novo_registro())
    mttr_atual = media(dados_atual["soma"], dados_atual["resolvidos"])
    mttr_anterior = media(dados_anterior["soma"], dados_anterior["resolvidos"])
    # 7) destaques (maior ocorrẽncia e maior MTTR)
    maior_ocorrencia, maior_mttr = calcular_destaques(por_hospital_atual)

    # 8) devolve tudo em um dicionário para os cards usarem
    return {
        "maquinas_por_mac": maquinas_por_mac,
        "por_mes": por_mes,
        "por_semana": por_semana,
        "por_hospital": por_hospital,
        "por_hospital_mes": por_hospital_mes,
        "por_hospital_atual": por_hospital_atual,
        "por_hospital_anterior": por_hospital_anterior,
        "meses_grafico": meses_grafico,
        "mes_atual_grafico": mes_atual_grafico,
        "mes_anterior_calculo": mes_anterior_calculo,
        "total_atual_vinculado": total_atual_vinculado,
        "dados_atual": dados_atual,
        "dados_anterior": dados_anterior,
        "mttr_atual": mttr_atual,
        "mttr_anterior": mttr_anterior,
        "variacao_ocorrencias": total_atual_vinculado - dados_anterior["total"],
        "variacao_mttr": mttr_atual - mttr_anterior,
        "maior_ocorrencia": maior_ocorrencia,
        "maior_mttr": maior_mttr
    }


# -----------------------------------------------------------------------------
# CARDS - cada função monta uma parte do JSON
# -----------------------------------------------------------------------------

def grafico_operacao_evolucao(estado, meta_sla_min):
    """Gráfico Evolução da Operação: escola de mensal e semanal."""
    # Listas que alimentam o Chart.js: rótulo, ocorrẽncias e MTTR
    labels_mensal, ocorrencias_mensal, mttr_mensal = [], [], []
    for chave in estado["meses_grafico"]:
        # Se o mẽs nao teve chamados, usa registro zerado
        dados = estado["por_mes"].get(chave, novo_registro())
        labels_mensal.append(rotulo_mes(chave))                  # ex.: "Nov/2026"
        ocorrencias_mensal.append(dados["total"])                # barras vermelhas
        mttr_mensal.append(media(dados["soma"], dados["resolvidos"]))  # linha ciano

    # O mesmo para a visão semanal (4 semanas)
    labels_semanal, ocorrencias_semanal, mttr_semanal = [], [], []
    for semana in range(1, 5):
        dados = estado["por_semana"].get(str(semana), novo_registro())
        labels_semanal.append(f"Sem. {semana}")
        ocorrencias_semanal.append(dados["total"])
        mttr_semanal.append(media(dados["soma"], dados["resolvidos"]))

    return {
        "Mensal": {
            "labels": labels_mensal,
            "ocorrencias": ocorrencias_mensal,
            "mttr": mttr_mensal,
            # A meta e a mesma em todos os meses (linha tracejada verde)
            "metaSla": [meta_sla_min] * len(labels_mensal)
        },
        "Semanal": {
            "labels": labels_semanal,
            "ocorrencias": ocorrencias_semanal,
            "mttr": mttr_semanal,
            "metaSla": [meta_sla_min] * len(labels_semanal)
        }
    }


def card_hospitais(estado):
    """Desempenho por Hospital: lista ordenada pela agregação feita no estado."""
    hospitais = []
    for chave, hospital in estado["por_hospital_atual"].items():
        # Busca o total do mesmo hospital no mês anterior (ou zero)
        anterior = estado["por_hospital_anterior"].get(chave, {"total": 0})
        hospitais.append({
            "id": hospital["id"],
            "nome": hospital["nome"],
            "ocorrencias": hospital["total"],
            "mttrMin": media(hospital["soma"], hospital["resolvidos"]),
            "variacao": hospital["total"] - anterior["total"]   # diferença absoluta
        })
    return hospitais


def card_regressao(estado):
    """Modo INVESTIGAR: regressão linear por hospital (3 reais + 1 previsto)."""
    meses_grafico = estado["meses_grafico"]
    por_hospital_mes = estado["por_hospital_mes"]
    regressao = {}

    for chave_hospital, dados_hospital in estado["por_hospital"].items():
        # Hospital sem chamado no período não entra na regressão
        if dados_hospital["total"] == 0:
            continue

        # Monta os pontos reais: quantos chamados em cada um dos 3 meses
        pontos = []
        contagens = por_hospital_mes.get(chave_hospital, {})
        for mes in meses_grafico:
            pontos.append(contagens.get(mes, 0))

        # Ajusta uma reta (y = inclinação * x + intercepto) pelos pontos
        quantidade = len(pontos)
        inclinacao, intercepto = np.polyfit(range(quantidade), pontos, 1)

        ultimo_indice = quantidade - 1
        reais, tendencia, predicao = [], [], []
        for indice in range(quantidade):
            # Valor da reta naquele mẽs, com uma casa decimal
            ajustado = arredondar_um(intercepto + inclinacao * indice)
            if ajustado < 0:
                ajustado = 0                      # não pode ser negativo
            reais.append(pontos[indice])          # ponto real (vermelho)
            tendencia.append(ajustado)            # linha da tendência (ciano)
            predicao.append(None)                 # ainda sem previsão

        # A linha de previsão começa no último mês real para emendar
        predicao[ultimo_indice] = tendencia[ultimo_indice]
        # Próximo mês = último indice + 1
        previsto = arredondar_um(intercepto + inclinacao * (ultimo_indice + 1))
        predicao.append(max(previsto, 0))         # laranja tracejada
        # Completa com nulo para o gráfico não ligar o ponto previsto ao real
        reais.append(None)
        tendencia.append(None)

        regressao[chave_hospital] = {
            "dadosReais": reais,
            "linhaHistorico": tendencia,
            "linhaPredicao": predicao
        }

    return regressao


def card_kpis(estado, meta_sla_min, limite_alertas):
    """Somente os numeros dos KPIs: textos e cores ficam no front."""
    maior_ocorrencia = estado["maior_ocorrencia"]
    maior_mttr = estado["maior_mttr"]

    return {
        "metaSlaMin": meta_sla_min,
        "limiteAlertas": limite_alertas,
        "totalOcorrencias": estado["total_atual_vinculado"],
        "variacaoOcorrencias": estado["variacao_ocorrencias"],
        "mttrMin": estado["mttr_atual"],
        "variacaoMttr": estado["variacao_mttr"],
        "hospitalMaiorOcorrencia": maior_ocorrencia["nome"],
        "hospitalMaiorOcorrenciaTotal": maior_ocorrencia["total"],
        "hospitalMaiorMttr": maior_mttr["nome"],
        "hospitalMaiorMttrMin": maior_mttr["minutos"]
    }


# -----------------------------------------------------------------------------
# MONTAGEM DO JSON FINAL
# -----------------------------------------------------------------------------

def processar(chamados, banco):
    # Agrega uma vez e reaproveita o estado em todos os cards
    estado = agregar(chamados, banco["maquinas"], banco["hospitais"])
    meta_sla_min = banco["meta_sla_min"]
    limite_alertas = banco["limite_alertas"]
    meses_grafico = estado["meses_grafico"]

    # Chaves do JSON: o front espera exatamente esses nomes
    return {
        "hospitais": card_hospitais(estado),
        "resumo": card_kpis(estado, meta_sla_min, limite_alertas),
        "periodos": grafico_operacao_evolucao(estado, meta_sla_min),
        "regressao": card_regressao(estado),
        # 3 meses reais + 1 mes previsto entre parenteses
        "labelsRegressao": [
            rotulo_mes(meses_grafico[0]),
            rotulo_mes(meses_grafico[1]),
            rotulo_mes(meses_grafico[2]),
            rotulo_mes(mes_seguinte(meses_grafico[2])) + " (Prev.)"
        ],
        # Texto do badge de comparacao no topo da tela
        "comparacao": (
            rotulo_mes(estado["mes_anterior_calculo"]) + " e " +
            rotulo_mes(estado["mes_atual_grafico"])
        )
    }


# -----------------------------------------------------------------------------
# EXECUÇÃO - grava no S3
# -----------------------------------------------------------------------------

def enviar_gold(id_empresa, dados):
    # Monta a chave, ex.: bucket-gold/jira/dashboard-gestor/empresa_1.json
    chave = GOLD.format(id_empresa=int(id_empresa))
    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=chave,
        Body=json.dumps(dados, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json"
    )
    print("Salvo no Gold:", chave)


def transformar():
    # Lê todos os chamados da Silver uma única vez
    chamados = ler_silver()
    print("Chamados na Silver:", len(chamados))

    # Gera um JSON por empresa
    for id_empresa in listar_empresas():
        try:
            banco = buscar_dados_banco(id_empresa)   # máquinas, hospitais e SLA
            dados = processar(chamados, banco)       # monta o JSON
            enviar_gold(id_empresa, dados)           # sobe para o S3
        except Exception as erro:
            # Se uma empresa falhar, as outras continuam
            print(f"Erro na empresa {id_empresa}: {erro}")


# So executa quando o arquivo e chamado diretamente (python silver_to_gold_ginfra.py)
if __name__ == "__main__":
    transformar()
