# =============================================================================
# SILVER TO GOLD - VISÃO FINANCEIRA (RICARDO FONTES)
# -----------------------------------------------------------------------------
# Etapa 1: resume cada dia da Silver de monitoramento num CSV pequeno
#          (pico, média, máximo e último valor de cada componente por terminal).
#          Dia que já tem resumo não é lido de novo (só o dia de hoje é refeito).
# Etapa 2: com os resumos dos últimos 90 dias + o catálogo de preços do MySQL,
#          calcula tudo o que a dashboard do Ricardo mostra e salva um JSON
#          por empresa na Gold. Os textos da tela ficam no front.
# =============================================================================

import pandas as pd
import numpy as np
import boto3
import json
import math
import os
import time
from io import BytesIO
from datetime import date, datetime, timedelta
from pathlib import Path
from dotenv import load_dotenv
import mysql.connector

BASE = Path(__file__).resolve().parents[2]
load_dotenv(BASE / ".env")

NOME_BUCKET = os.getenv("NOME_BUCKET")
PREFIXO_SILVER = os.getenv("SILVER_PREFIX_FINAN", "bucket-silver/")
s3 = boto3.client("s3")

GOLD_RESUMO = "bucket-gold/monitoramento/financeiro/resumo_diario"
GOLD_PAINEL = "bucket-gold/monitoramento/dashboard-financeiro"

# regras de negócio (spec da visão financeira)
JANELA_DIAS = 90
FOLGA = 0.30
LIMITE = 85
ALERTA = 70
HORIZONTE_MESES = 6
MIN_SEMANAS_REGRESSAO = 4
MULTIPLO_RAM_GB = 8

# identificador do componente no banco (componente_monitorado.identificador)
COMPONENTES = {
    "cpu_pct": "cpu_usada_pct",
    "ram_pct": "memoria_usada_pct",
    "disco_pct": "disco_usado_pct",
    "cpu_threads": "quantidade_nucleos",
    "ram_total_gb": "memoria_total_gb",
    "disco_total_gb": "disco_total_gb",
}


# -----------------------------------------------------------------------------
# BANCO
# -----------------------------------------------------------------------------

def conectar_banco():
    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE")
    )

    return conexao


def buscar_equipamentos():
    conexao = conectar_banco()

    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute("select id, mac_address as mac, fk_empresa as id_empresa, fk_hospital as id_hospital from equipamento")
        equipamentos = cursor.fetchall()
        cursor.close()

        return pd.DataFrame(equipamentos, columns=["id", "mac", "id_empresa", "id_hospital"])

    finally:
        conexao.close()


# -----------------------------------------------------------------------------
# ETAPA 1 - RESUMO DIÁRIO
# -----------------------------------------------------------------------------

def caminho_resumo(id_empresa, dia):
    return f"{GOLD_RESUMO}/empresa_{id_empresa}/{dia:%Y-%m-%d}.csv"


def prefixo_dia(prefixo, id_empresa, id_hospital, mac, dia):
    mac = mac.replace(":", "-")  # na Silver o caminho usa "-", a coluna mac continua com ":"
    return f"{prefixo}empresa_{id_empresa}/hospital_{id_hospital}/{mac}/{dia:%Y}/{dia:%m}/{dia:%d}/"


def ler_arquivo_silver(caminho):
    resposta = s3.get_object(Bucket=NOME_BUCKET, Key=caminho)

    return pd.read_csv(BytesIO(resposta["Body"].read()), sep=";")


def arquivo_existe(caminho):
    try:
        s3.head_object(Bucket=NOME_BUCKET, Key=caminho)
        return True

    except s3.exceptions.ClientError as erro:
        if erro.response["Error"]["Code"] in ["404", "NoSuchKey", "NotFound"]:
            return False
        raise


def resumir_dia(dados):
    dados = dados.copy()
    dados["horario"] = pd.to_datetime(dados["horario"], errors="coerce")
    dados["valor"] = pd.to_numeric(dados["valor"], errors="coerce")
    dados = dados.dropna(subset=["horario", "valor"]).sort_values("horario")

    resumo = dados.groupby(["id_empresa", "id_hospital", "mac", "componente"]).agg(
        pico=("valor", lambda valores: valores.quantile(0.95)),  # p95: um pico de 1 segundo não conta
        media=("valor", "mean"),
        maximo=("valor", "max"),
        ultimo=("valor", "last"),  # já está ordenado por horário
        amostras=("valor", "count"),
    ).reset_index()

    resumo.insert(3, "dia", dados["horario"].dt.strftime("%Y-%m-%d").iloc[0])

    return resumo


def atualizar_resumos(hoje):
    equipamentos = buscar_equipamentos()

    for id_empresa, terminais in equipamentos.groupby("id_empresa"):
        for i in range(JANELA_DIAS):
            dia = hoje - timedelta(days=i)
            caminho = caminho_resumo(id_empresa, dia)

            # dia com resumo pronto não muda mais; hoje ainda está acontecendo e ontem
            # pode ter recebido dados depois da última execução antes da meia-noite
            if dia < hoje - timedelta(days=1) and arquivo_existe(caminho):
                continue

            partes = []
            for _, terminal in terminais.iterrows():
                prefixo = prefixo_dia(PREFIXO_SILVER, id_empresa, terminal["id_hospital"], terminal["mac"], dia)

                for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=NOME_BUCKET, Prefix=prefixo):
                    for objeto in pagina.get("Contents", []):
                        if objeto["Key"].endswith(".csv"):
                            partes.append(ler_arquivo_silver(objeto["Key"]))

            if not partes:
                continue

            resumo = resumir_dia(pd.concat(partes, ignore_index=True))

            s3.put_object(
                Bucket=NOME_BUCKET,
                Key=caminho,
                Body=resumo.to_csv(index=False, sep=";").encode("utf-8")
            )

            print("Resumo salvo:", caminho)


# -----------------------------------------------------------------------------
# ETAPA 2 - CÁLCULOS DO PAINEL (funções que não acessam a AWS)
# -----------------------------------------------------------------------------

def vazio(valor):
    # None, NaN ou ausente
    return valor is None or (isinstance(valor, float) and math.isnan(valor))


def classificar_situacao(pico_cpu, pico_ram):
    # necessidade = pico + 30% de folga; comparada com 100% do hardware instalado
    necessidade = max(pico_cpu, pico_ram) * (1 + FOLGA)

    if necessidade < ALERTA:
        return "Superdimensionado"
    if necessidade >= 100:
        return "No limite"
    return "Adequado"


def calcular_ociosa(pico_ram, ram_total_gb, preco_por_gb):
    if vazio(ram_total_gb) or vazio(preco_por_gb):
        return None

    necessaria_gb = pico_ram / 100 * (1 + FOLGA) * ram_total_gb
    necessaria_gb = math.ceil(necessaria_gb / MULTIPLO_RAM_GB) * MULTIPLO_RAM_GB  # pentes de 8 GB
    ociosa_gb = max(ram_total_gb - necessaria_gb, 0)

    return round(ociosa_gb * preco_por_gb, 2)


def serie_semanal(resumos_mac_comp):
    # maior pico de cada semana, contando as semanas a partir do primeiro dia com dado
    dias = pd.to_datetime(resumos_mac_comp["dia"])
    semana = (dias - dias.min()).dt.days // 7

    return resumos_mac_comp.groupby(semana)["pico"].max().sort_index().tolist()


def prever_limite(serie, hoje):
    if serie and serie[-1] >= LIMITE:
        return True, hoje  # já passou do limite: comprar agora

    if len(serie) < MIN_SEMANAS_REGRESSAO:
        return False, None  # pouco histórico para prever

    x = np.arange(len(serie))
    inclinacao, intercepto = np.polyfit(x, serie, 1)  # regressão linear

    if inclinacao <= 0:
        return False, None  # uso estável ou caindo

    atual = inclinacao * x[-1] + intercepto
    semanas = (LIMITE - atual) / inclinacao

    if semanas <= 0:
        return True, hoje

    return False, hoje + timedelta(weeks=float(semanas))


def meses_horizonte(hoje):
    meses = []
    ano, mes = hoje.year, hoje.month

    for _ in range(HORIZONTE_MESES):
        meses.append(f"{ano}-{mes:02d}")
        mes += 1
        if mes > 12:
            ano, mes = ano + 1, 1

    return meses


def gasto_mensal(compras, hoje):
    lista = []
    acumulado = 0.0

    for mes in meses_horizonte(hoje):
        valor = sum(c["valor"] for c in compras if c["mes"] == mes and not vazio(c["valor"]))
        acumulado += valor
        lista.append({"mes": mes, "valor": round(valor, 2), "acumulado": round(acumulado, 2)})

    return lista


def demanda_hospital(terminais, ram_essencial, threads_essencial):
    for terminal in terminais:
        if vazio(terminal["ram_total_gb"]) or vazio(terminal["cpu_threads"]):
            return None

    for terminal in terminais:
        ram_necessaria = terminal["pico"]["ram"] / 100 * (1 + FOLGA) * terminal["ram_total_gb"]
        threads_necessarias = terminal["pico"]["cpu"] / 100 * (1 + FOLGA) * terminal["cpu_threads"]

        if ram_necessaria > ram_essencial or threads_necessarias > threads_essencial:
            return "alta"

    return "leve"


def numero(valor):
    # converte para float do Python (o json não aceita numpy) e NaN vira None
    if vazio(valor):
        return None
    return round(float(valor), 2)


def item_catalogo(catalogo, configuracao, categoria):
    # primeira linha do catálogo daquela configuração e categoria (ou None)
    if catalogo.empty:
        return None

    linhas = catalogo[(catalogo["configuracao"] == configuracao) & (catalogo["categoria"] == categoria)]
    if linhas.empty:
        return None

    return linhas.iloc[0]


def montar_configuracao(catalogo, configuracao):
    if catalogo.empty:
        return {"itens": [], "total": None}

    linhas = catalogo[catalogo["configuracao"] == configuracao]
    itens = []
    for _, linha in linhas.iterrows():
        itens.append({
            "categoria": linha["categoria"],
            "nome": linha["nome"],
            "preco": numero(linha["preco"]),
            "loja": None if vazio(linha["loja"]) else linha["loja"],
            "link": None if vazio(linha["link"]) else linha["link"],
        })

    precos = [item["preco"] for item in itens]
    total = None if not precos or None in precos else round(sum(precos), 2)

    return {"itens": itens, "total": total}


def buscar_precos(catalogo, avisos):
    # preços das peças de expansão (as compras previstas são sempre expansões)
    expansao_ram = item_catalogo(catalogo, "expansao", "RAM")
    expansao_disco = item_catalogo(catalogo, "expansao", "Armazenamento")

    precos = {"ram": None, "disco": None, "por_gb": None, "item_ram": None, "item_disco": None}

    if expansao_ram is not None:
        precos["item_ram"] = expansao_ram["nome"]
        precos["ram"] = numero(expansao_ram["preco"])
        if precos["ram"] is not None:
            precos["por_gb"] = precos["ram"] / float(expansao_ram["capacidade"])

    if expansao_disco is not None:
        precos["item_disco"] = expansao_disco["nome"]
        precos["disco"] = numero(expansao_disco["preco"])

    if catalogo.empty or catalogo["preco"].isna().all():
        avisos.append("Preços ainda não consultados")

    return precos


def prever_compras(dados, precos, meses, hoje):
    # para RAM, disco e CPU: quando o uso chega a 85% e quanto custa a peça
    compras = []

    for papel, categoria, item, valor in [
        ("ram_pct", "RAM", precos["item_ram"], precos["ram"]),
        ("disco_pct", "Armazenamento", precos["item_disco"], precos["disco"]),
        ("cpu_pct", "CPU", "CPU no limite · avaliar Plus", None),  # CPU não se compra em partes
    ]:
        linhas = dados[dados["componente"] == COMPONENTES[papel]]
        if linhas.empty:
            continue

        agora, data = prever_limite(serie_semanal(linhas), hoje)
        if data is None:
            continue

        mes = f"{data:%Y-%m}"
        compras.append({
            "categoria": categoria,
            "item": item,
            "quando": mes,
            "mes": mes,
            "agora": agora,
            "valor": valor,
            "no_horizonte": mes in meses,
        })

    # a mais urgente primeiro: "agora" e depois pelo mês
    compras.sort(key=lambda compra: (not compra["agora"], compra["mes"]))

    return compras


def montar_terminal(equipamento, dados, nomes_hospitais, precos, meses, hoje, avisos):
    nome = f"Terminal {int(equipamento['id']):03d}"

    def pico(papel):  # maior pico diário da janela
        linhas = dados[dados["componente"] == COMPONENTES[papel]]
        return None if linhas.empty else numero(linhas["pico"].max())

    def total(papel):  # capacidade instalada: valor do dia mais recente
        linhas = dados[dados["componente"] == COMPONENTES[papel]].sort_values("data")
        return None if linhas.empty else numero(linhas["ultimo"].iloc[-1])

    picos = {"cpu": pico("cpu_pct"), "ram": pico("ram_pct"), "disco": pico("disco_pct")}
    ram_total = total("ram_total_gb")
    if ram_total is None:
        avisos.append(f"{nome} sem RAM total coletada")

    situacao = None
    if picos["cpu"] is None or picos["ram"] is None:
        avisos.append(f"{nome} sem CPU ou RAM coletada")
    else:
        situacao = classificar_situacao(picos["cpu"], picos["ram"])

    # só terminal superdimensionado tem capacidade ociosa
    ociosa = None
    if situacao == "Superdimensionado":
        ociosa = calcular_ociosa(picos["ram"], ram_total, precos["por_gb"])
    elif situacao is not None:
        ociosa = 0.0

    compras = prever_compras(dados, precos, meses, hoje)

    return {
        "id": int(equipamento["id"]),
        "nome": nome,
        "mac": equipamento["mac"],
        "id_hospital": int(equipamento["id_hospital"]),
        "hospital": nomes_hospitais.get(equipamento["id_hospital"]),
        "cpu_threads": total("cpu_threads"),
        "ram_total_gb": ram_total,
        "disco_total_gb": total("disco_total_gb"),
        "pico": picos,
        "situacao": situacao,
        "ociosa": ociosa,
        "proxima_acao": compras[0] if compras else None,
        "compras": compras,
    }


def montar_gastos(terminais, nomes_hospitais, hoje):
    # só entram compras dentro dos 6 meses e com preço
    compras_horizonte = []
    for terminal in terminais:
        for compra in terminal["compras"]:
            if compra["no_horizonte"] and not vazio(compra["valor"]):
                compras_horizonte.append(dict(compra, id_hospital=terminal["id_hospital"]))

    gasto_por_hospital = []
    for id_hospital in sorted({compra["id_hospital"] for compra in compras_horizonte}):
        do_hospital = [compra for compra in compras_horizonte if compra["id_hospital"] == id_hospital]

        por_categoria = {}
        for compra in do_hospital:
            por_categoria[compra["categoria"]] = round(por_categoria.get(compra["categoria"], 0) + compra["valor"], 2)

        gasto_por_hospital.append({
            "id_hospital": int(id_hospital),
            "hospital": nomes_hospitais.get(id_hospital),
            "valor": round(sum(compra["valor"] for compra in do_hospital), 2),
            "por_categoria": por_categoria,
            "mensal": gasto_mensal(do_hospital, hoje),  # usado pelo filtro de hospital do gráfico
        })

    return gasto_mensal(compras_horizonte, hoje), gasto_por_hospital


def montar_hospitais(terminais, resumos, nomes_hospitais, catalogo):
    # demanda leve = todos os terminais do hospital cabem no Apolo D Essencial
    ram_essencial = item_catalogo(catalogo, "essencial", "RAM")
    cpu_essencial = item_catalogo(catalogo, "essencial", "CPU")

    hospitais = []
    for id_hospital in sorted({terminal["id_hospital"] for terminal in terminais}):
        do_hospital = [terminal for terminal in terminais if terminal["id_hospital"] == id_hospital]
        rams = [terminal["ram_total_gb"] for terminal in do_hospital if terminal["ram_total_gb"] is not None]
        uso_ram = resumos[(resumos["id_hospital"] == id_hospital) & (resumos["componente"] == COMPONENTES["ram_pct"])]["media"]

        demanda = None
        if ram_essencial is not None and cpu_essencial is not None:
            demanda = demanda_hospital(do_hospital, float(ram_essencial["capacidade"]), float(cpu_essencial["capacidade"]))

        hospitais.append({
            "id": int(id_hospital),
            "nome": nomes_hospitais.get(id_hospital),
            "terminais": len(do_hospital),
            "ram_media_gb": round(sum(rams) / len(rams), 1) if rams else None,
            "uso_ram_medio": numero(uso_ram.mean()) if not uso_ram.empty else None,
            "demanda": demanda,
        })

    return hospitais


def montar_painel(resumos, equipamentos, hospitais, catalogo, hoje):
    avisos = []

    if resumos.empty:  # primeira execução: ainda não há resumo nenhum
        resumos = pd.DataFrame(columns=["id_empresa", "id_hospital", "mac", "dia", "componente",
                                        "pico", "media", "maximo", "ultimo", "amostras"])

    # só os últimos 90 dias
    inicio = hoje - timedelta(days=JANELA_DIAS - 1)
    resumos = resumos.copy()
    resumos["data"] = pd.to_datetime(resumos["dia"]).dt.date
    resumos = resumos[(resumos["data"] >= inicio) & (resumos["data"] <= hoje)]

    precos = buscar_precos(catalogo, avisos)
    nomes_hospitais = dict(zip(hospitais["id"], hospitais["nome"]))
    meses = meses_horizonte(hoje)

    # 1) cada terminal com coleta na janela
    terminais = []
    for _, equipamento in equipamentos.sort_values("id").iterrows():
        dados = resumos[resumos["mac"].str.upper() == str(equipamento["mac"]).upper()]
        if not dados.empty:
            terminais.append(montar_terminal(equipamento, dados, nomes_hospitais, precos, meses, hoje, avisos))

    # 2) gastos, 3) hospitais e 4) configurações
    sem_precos = precos["ram"] is None or precos["disco"] is None
    mensal, gasto_por_hospital = montar_gastos(terminais, nomes_hospitais, hoje)
    if sem_precos:
        mensal, gasto_por_hospital = [], []

    essencial = montar_configuracao(catalogo, "essencial")
    plus = montar_configuracao(catalogo, "plus")
    economia = None
    if essencial["total"] is not None and plus["total"] is not None:
        economia = round(plus["total"] - essencial["total"], 2)

    ociosas = [t["ociosa"] for t in terminais if t["situacao"] == "Superdimensionado" and t["ociosa"] is not None]

    precos_consultados_em = None
    if not catalogo.empty and not catalogo["preco"].isna().all():
        precos_consultados_em = pd.to_datetime(catalogo["consultado_em"]).max().strftime("%Y-%m-%d")

    return {
        "gerado_em": datetime.now().isoformat(timespec="seconds"),
        "dias_base": int(resumos["dia"].nunique()),
        "precos_consultados_em": precos_consultados_em,
        "kpis": {
            "terminais": len(terminais),
            "superdimensionados": sum(t["situacao"] == "Superdimensionado" for t in terminais),
            "adequados": sum(t["situacao"] == "Adequado" for t in terminais),
            "no_limite": sum(t["situacao"] == "No limite" for t in terminais),
            "ociosa_total": None if precos["por_gb"] is None else round(sum(ociosas), 2),
            "gasto_6_meses": None if sem_precos else round(sum(m["valor"] for m in mensal), 2),
        },
        "terminais": terminais,
        "gasto_mensal": mensal,
        "gasto_por_hospital": gasto_por_hospital,
        "hospitais": montar_hospitais(terminais, resumos, nomes_hospitais, catalogo),
        "configuracoes": {"essencial": essencial, "plus": plus, "economia_por_terminal": economia},
        "avisos": avisos,
    }


# -----------------------------------------------------------------------------
# ETAPA 2 - LEITURA E GRAVAÇÃO
# -----------------------------------------------------------------------------

def ler_resumos(id_empresa, hoje):
    partes = []

    for i in range(JANELA_DIAS):
        caminho = caminho_resumo(id_empresa, hoje - timedelta(days=i))
        if arquivo_existe(caminho):
            partes.append(ler_arquivo_silver(caminho))  # mesmo leitor de CSV com ";"

    if not partes:
        return pd.DataFrame()

    return pd.concat(partes, ignore_index=True)


def buscar_hospitais():
    conexao = conectar_banco()

    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute("select id, nome from hospital")
        hospitais = cursor.fetchall()
        cursor.close()

        return pd.DataFrame(hospitais, columns=["id", "nome"])

    finally:
        conexao.close()


def buscar_catalogo():
    conexao = conectar_banco()

    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute("select configuracao, categoria, nome, capacidade, preco, loja, link, consultado_em from catalogo_componente")
        catalogo = cursor.fetchall()
        cursor.close()

        return pd.DataFrame(catalogo)

    except mysql.connector.Error as erro:
        print("Catálogo de preços indisponível:", erro)  # tabela ainda não criada
        return pd.DataFrame()

    finally:
        conexao.close()


def salvar_painel(id_empresa, painel):
    caminho = f"{GOLD_PAINEL}/empresa_{id_empresa}.json"

    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=caminho,
        Body=json.dumps(painel, ensure_ascii=False, indent=4).encode("utf-8"),
        ContentType="application/json"
    )

    print("Painel salvo:", caminho)


# -----------------------------------------------------------------------------
# EXECUÇÃO
# -----------------------------------------------------------------------------

def executar_financeiro(hoje):
    atualizar_resumos(hoje)

    equipamentos = buscar_equipamentos()
    hospitais = buscar_hospitais()
    catalogo = buscar_catalogo()

    for id_empresa, terminais in equipamentos.groupby("id_empresa"):
        resumos = ler_resumos(id_empresa, hoje)
        painel = montar_painel(resumos, terminais, hospitais, catalogo, hoje)
        salvar_painel(id_empresa, painel)


def iniciar_financeiro():
    while True:  # roda de hora em hora
        try:
            print("Iniciando Silver to Gold financeiro...")
            executar_financeiro(date.today())
            print("Silver to Gold financeiro finalizado!")
            time.sleep(3600)

        except KeyboardInterrupt:  # ctrl + c encerra
            print("Silver to Gold financeiro encerrado")
            break

        except Exception as erro:
            print(f"erro no Silver to Gold financeiro: {erro}")
            time.sleep(3600)


if __name__ == "__main__":
    iniciar_financeiro()
