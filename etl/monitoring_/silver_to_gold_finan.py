import pandas as pd
import numpy as np
import boto3
import json
import math
import logging
import os
from io import BytesIO
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from urllib.parse import unquote_plus
from botocore.config import Config
import mysql.connector

logger = logging.getLogger()
logger.setLevel(logging.INFO)

NOME_BUCKET = os.environ["NOME_BUCKET"]
PREFIXO_SILVER = os.getenv("SILVER_PREFIX_FINAN", "bucket-silver/")
LEITURAS_PARALELAS = 16
MARGEM_LAMBDA_MS = 180000
FUSO_BR = timezone(timedelta(hours=-3))

s3 = boto3.client(
    "s3",
    config=Config(connect_timeout=5, read_timeout=15, retries={"max_attempts": 2},
                  max_pool_connections=LEITURAS_PARALELAS),
)

GOLD_RESUMO = "bucket-gold/monitoramento/financeiro/resumo_diario"
GOLD_PAINEL = "bucket-gold/monitoramento/dashboard-financeiro"

JANELA_DIAS = 90
SUPERDIMENSIONADO = 35
HORIZONTE_MESES = 6
PREVISAO_MAXIMA_MESES = 12
MIN_SEMANAS_REGRESSAO = 4
MULTIPLO_RAM_GB = 8

COMPONENTES = {
    "cpu_pct": "cpu_usada_pct",
    "ram_pct": "memoria_usada_pct",
    "disco_pct": "disco_usado_pct",
    "cpu_threads": "quantidade_nucleos",
    "ram_total_gb": "memoria_total_gb",
    "disco_total_gb": "disco_total_gb",
}


def conectar_banco():
    conexao = mysql.connector.connect(
        host=os.environ["DB_HOST"],
        port=int(os.getenv("DB_PORT", "3306")),
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        database=os.environ["DB_DATABASE"],
        connection_timeout=5
    )

    return conexao


def consultar(conexao, sql, colunas=None):
    cursor = conexao.cursor(dictionary=True)
    try:
        cursor.execute(sql)
        linhas = cursor.fetchall()
    finally:
        cursor.close()

    if colunas is None:
        return pd.DataFrame(linhas)
    return pd.DataFrame(linhas, columns=colunas)


def buscar_equipamentos(conexao):
    return consultar(conexao, "select id, mac_address as mac, fk_empresa as id_empresa, fk_hospital as id_hospital from equipamento",
                     ["id", "mac", "id_empresa", "id_hospital"])


def buscar_limites(conexao):
    return consultar(conexao, "select e.mac_address as mac, cm.identificador as componente, ec.limite_max from equip_comp ec join equipamento e on ec.fk_equipamento = e.id join componente_monitorado cm on ec.fk_componente = cm.id where ec.situacao = 'ativo'",
                     ["mac", "componente", "limite_max"])


def buscar_hospitais(conexao):
    return consultar(conexao, "select id, nome from hospital", ["id", "nome"])


def buscar_catalogo(conexao):
    try:
        return consultar(conexao, "select configuracao, categoria, nome, capacidade, preco, loja, link, consultado_em from catalogo_componente")
    except mysql.connector.Error as erro:
        logger.warning("Catálogo de preços indisponível: %s", erro)
        return pd.DataFrame()


def carregar_cadastro():
    conexao = conectar_banco()
    try:
        return (buscar_equipamentos(conexao), buscar_hospitais(conexao),
                buscar_catalogo(conexao), buscar_limites(conexao))
    finally:
        conexao.close()


def caminho_resumo(id_empresa, dia):
    return f"{GOLD_RESUMO}/empresa_{id_empresa}/{dia:%Y-%m-%d}.csv"


def prefixo_dia(prefixo, id_empresa, id_hospital, mac, dia):
    mac = mac.replace(":", "-")
    return f"{prefixo}empresa_{id_empresa}/hospital_{id_hospital}/{mac}/{dia:%Y}/{dia:%m}/{dia:%d}/"


def ler_arquivo_silver(caminho):
    resposta = s3.get_object(Bucket=NOME_BUCKET, Key=caminho)

    return pd.read_csv(BytesIO(resposta["Body"].read()), sep=";")


def ler_varios(caminhos):
    with ThreadPoolExecutor(max_workers=LEITURAS_PARALELAS) as executor:
        return list(executor.map(ler_arquivo_silver, caminhos))


def listar_chaves(prefixo):
    chaves = []
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=NOME_BUCKET, Prefix=prefixo):
        for objeto in pagina.get("Contents", []):
            chaves.append(objeto["Key"])
    return chaves


def resumir_dia(dados):
    dados = dados.copy()
    dados["horario"] = pd.to_datetime(dados["horario"], errors="coerce")
    dados["valor"] = pd.to_numeric(dados["valor"], errors="coerce")
    dados = dados.dropna(subset=["horario", "valor"]).sort_values("horario")

    resumo = dados.groupby(["id_empresa", "id_hospital", "mac", "componente"]).agg(
        pico=("valor", lambda valores: valores.quantile(0.95)),
        media=("valor", "mean"),
        maximo=("valor", "max"),
        ultimo=("valor", "last"),
        amostras=("valor", "count"),
    ).reset_index()

    resumo.insert(3, "dia", dados["horario"].dt.strftime("%Y-%m-%d").iloc[0])

    return resumo


def atualizar_resumos(hoje, equipamentos, tempo_restante=None):
    for id_empresa, terminais in equipamentos.groupby("id_empresa"):
        existentes = set(listar_chaves(f"{GOLD_RESUMO}/empresa_{id_empresa}/"))

        for i in range(JANELA_DIAS):
            dia = hoje - timedelta(days=i)
            caminho = caminho_resumo(id_empresa, dia)

            if dia < hoje - timedelta(days=1) and caminho in existentes:
                continue

            if tempo_restante is not None and tempo_restante() < MARGEM_LAMBDA_MS:
                logger.warning("Tempo da Lambda acabando: os dias que faltam ficam para a próxima execução")
                return

            resumir_dia_empresa(id_empresa, terminais, dia)


def resumir_dia_empresa(id_empresa, terminais, dia):
    chaves = []
    for _, terminal in terminais.iterrows():
        prefixo = prefixo_dia(PREFIXO_SILVER, id_empresa, terminal["id_hospital"], terminal["mac"], dia)
        chaves += [chave for chave in listar_chaves(prefixo) if chave.endswith(".csv")]

    partes = ler_varios(chaves)

    if not partes:
        return

    resumo = resumir_dia(pd.concat(partes, ignore_index=True))
    caminho = caminho_resumo(id_empresa, dia)

    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=caminho,
        Body=resumo.to_csv(index=False, sep=";").encode("utf-8")
    )

    logger.info("Resumo salvo: %s", caminho)


def vazio(valor):
    return valor is None or (isinstance(valor, float) and math.isnan(valor))


def classificar_situacao(pico_cpu, pico_ram, limite_cpu, limite_ram):
    if pico_cpu >= limite_cpu or pico_ram >= limite_ram:
        return "No limite"
    if max(pico_cpu, pico_ram) < SUPERDIMENSIONADO:
        return "Superdimensionado"
    return "Adequado"


def calcular_ociosa(pico_ram, limite_ram, ram_total_gb, preco_por_gb):
    if vazio(ram_total_gb) or vazio(preco_por_gb):
        return None

    necessaria_gb = pico_ram / limite_ram * ram_total_gb
    necessaria_gb = math.ceil(necessaria_gb / MULTIPLO_RAM_GB) * MULTIPLO_RAM_GB
    ociosa_gb = max(ram_total_gb - necessaria_gb, 0)

    return round(ociosa_gb * preco_por_gb, 2)


def serie_semanal(resumos_mac_comp):
    dias = pd.to_datetime(resumos_mac_comp["dia"])
    semana = (dias - dias.min()).dt.days // 7

    return resumos_mac_comp.groupby(semana)["pico"].max().sort_index().tolist()


def prever_limite(serie, limite, hoje):
    if serie and serie[-1] >= limite:
        return True, hoje

    if len(serie) < MIN_SEMANAS_REGRESSAO:
        return False, None

    x = np.arange(len(serie))
    inclinacao, intercepto = np.polyfit(x, serie, 1)

    if inclinacao <= 0:
        return False, None

    atual = inclinacao * x[-1] + intercepto
    semanas = (limite - atual) / inclinacao

    if semanas <= 0:
        return True, hoje

    if semanas > PREVISAO_MAXIMA_MESES * 30 / 7:
        return False, None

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
        if vazio(terminal["limite"]["ram"]) or vazio(terminal["limite"]["cpu"]):
            return None

    for terminal in terminais:
        ram_necessaria = terminal["pico"]["ram"] / terminal["limite"]["ram"] * terminal["ram_total_gb"]
        threads_necessarias = terminal["pico"]["cpu"] / terminal["limite"]["cpu"] * terminal["cpu_threads"]

        if ram_necessaria > ram_essencial or threads_necessarias > threads_essencial:
            return "alta"

    return "leve"


def numero(valor):
    if vazio(valor):
        return None
    return round(float(valor), 2)


def item_catalogo(catalogo, configuracao, categoria):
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


def prever_compras(dados, limites, precos, meses, hoje):
    compras = []

    for papel, categoria, item, valor in [
        ("ram_pct", "RAM", precos["item_ram"], precos["ram"]),
        ("disco_pct", "Armazenamento", precos["item_disco"], precos["disco"]),
        ("cpu_pct", "CPU", "CPU no limite · avaliar Plus", None),
    ]:
        linhas = dados[dados["componente"] == COMPONENTES[papel]]
        limite = limites[papel.replace("_pct", "")]
        if linhas.empty or limite is None:
            continue

        agora, data = prever_limite(serie_semanal(linhas), limite, hoje)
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

    compras.sort(key=lambda compra: (not compra["agora"], compra["mes"]))

    return compras


def montar_terminal(equipamento, dados, limites_mac, nomes_hospitais, precos, meses, hoje, avisos):
    nome = f"Terminal {int(equipamento['id']):03d}"

    def pico(papel):
        linhas = dados[dados["componente"] == COMPONENTES[papel]]
        return None if linhas.empty else numero(linhas["pico"].max())

    def total(papel):
        linhas = dados[dados["componente"] == COMPONENTES[papel]].sort_values("data")
        return None if linhas.empty else numero(linhas["ultimo"].iloc[-1])

    def limite(papel):
        linhas = limites_mac[limites_mac["componente"] == COMPONENTES[papel]]
        return None if linhas.empty else numero(linhas["limite_max"].iloc[0])

    picos = {"cpu": pico("cpu_pct"), "ram": pico("ram_pct"), "disco": pico("disco_pct")}
    limites = {"cpu": limite("cpu_pct"), "ram": limite("ram_pct"), "disco": limite("disco_pct")}
    ram_total = total("ram_total_gb")
    if ram_total is None:
        avisos.append(f"{nome} sem RAM total coletada")

    situacao = None
    if picos["cpu"] is None or picos["ram"] is None:
        avisos.append(f"{nome} sem CPU ou RAM coletada")
    elif limites["cpu"] is None or limites["ram"] is None:
        avisos.append(f"{nome} sem limite de CPU ou RAM cadastrado na equip_comp")
    else:
        situacao = classificar_situacao(picos["cpu"], picos["ram"], limites["cpu"], limites["ram"])

    ociosa = None
    if situacao == "Superdimensionado":
        ociosa = calcular_ociosa(picos["ram"], limites["ram"], ram_total, precos["por_gb"])
    elif situacao is not None:
        ociosa = 0.0

    compras = prever_compras(dados, limites, precos, meses, hoje)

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
        "limite": limites,
        "situacao": situacao,
        "ociosa": ociosa,
        "proxima_acao": compras[0] if compras else None,
        "compras": compras,
    }


def montar_gastos(terminais, nomes_hospitais, hoje):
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
            "mensal": gasto_mensal(do_hospital, hoje),
        })

    return gasto_mensal(compras_horizonte, hoje), gasto_por_hospital


def montar_hospitais(terminais, resumos, nomes_hospitais, catalogo):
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


def montar_painel(resumos, equipamentos, hospitais, catalogo, limites, hoje):
    avisos = []

    if resumos.empty:
        resumos = pd.DataFrame(columns=["id_empresa", "id_hospital", "mac", "dia", "componente",
                                        "pico", "media", "maximo", "ultimo", "amostras"])

    inicio = hoje - timedelta(days=JANELA_DIAS - 1)
    resumos = resumos.copy()
    resumos["data"] = pd.to_datetime(resumos["dia"]).dt.date
    resumos = resumos[(resumos["data"] >= inicio) & (resumos["data"] <= hoje)]

    precos = buscar_precos(catalogo, avisos)
    nomes_hospitais = dict(zip(hospitais["id"], hospitais["nome"]))
    meses = meses_horizonte(hoje)

    terminais = []
    for _, equipamento in equipamentos.sort_values("id").iterrows():
        dados = resumos[resumos["mac"].str.upper() == str(equipamento["mac"]).upper()]
        limites_mac = limites[limites["mac"].str.upper() == str(equipamento["mac"]).upper()]
        if not dados.empty:
            terminais.append(montar_terminal(equipamento, dados, limites_mac, nomes_hospitais, precos, meses, hoje, avisos))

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
        "gerado_em": datetime.now(FUSO_BR).isoformat(timespec="seconds"),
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


def ler_resumos(id_empresa, hoje):
    existentes = set(listar_chaves(f"{GOLD_RESUMO}/empresa_{id_empresa}/"))
    janela = [caminho_resumo(id_empresa, hoje - timedelta(days=i)) for i in range(JANELA_DIAS)]

    partes = ler_varios([caminho for caminho in janela if caminho in existentes])

    if not partes:
        return pd.DataFrame()

    return pd.concat(partes, ignore_index=True)


def salvar_painel(id_empresa, painel):
    caminho = f"{GOLD_PAINEL}/empresa_{id_empresa}.json"

    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=caminho,
        Body=json.dumps(painel, ensure_ascii=False, indent=4).encode("utf-8"),
        ContentType="application/json"
    )

    logger.info("Painel salvo: %s", caminho)


def executar_financeiro(hoje, tempo_restante=None):
    equipamentos, hospitais, catalogo, limites = carregar_cadastro()
    atualizar_resumos(hoje, equipamentos, tempo_restante)

    for id_empresa, terminais in equipamentos.groupby("id_empresa"):
        resumos = ler_resumos(id_empresa, hoje)
        painel = montar_painel(resumos, terminais, hospitais, catalogo, limites, hoje)
        salvar_painel(id_empresa, painel)


def ler_chave_silver(chave):
    if not chave.startswith(PREFIXO_SILVER):
        return None

    partes = chave[len(PREFIXO_SILVER):].split("/")

    try:
        id_empresa = int(partes[0].replace("empresa_", ""))
        dia = date(int(partes[3]), int(partes[4]), int(partes[5]))
    except (IndexError, ValueError):
        return None

    return id_empresa, dia


def lambda_handler(event, context):
    if not (event or {}).get("Records"):
        hoje = datetime.now(FUSO_BR).date()
        tempo_restante = context.get_remaining_time_in_millis if context is not None else None
        executar_financeiro(hoje, tempo_restante)
        return {"statusCode": 200, "body": "Execução completa"}

    alterados = set()
    for registro in event.get("Records", []):
        achado = ler_chave_silver(unquote_plus(registro["s3"]["object"]["key"]))
        if achado is not None:
            alterados.add(achado)

    if not alterados:
        return {"statusCode": 200, "body": "Nenhum arquivo do silver no evento"}

    hoje = datetime.now(FUSO_BR).date()
    equipamentos, hospitais, catalogo, limites = carregar_cadastro()

    for id_empresa, dia in sorted(alterados):
        terminais = equipamentos[equipamentos["id_empresa"] == id_empresa]
        resumir_dia_empresa(id_empresa, terminais, dia)

    for id_empresa in sorted({id_empresa for id_empresa, _ in alterados}):
        terminais = equipamentos[equipamentos["id_empresa"] == id_empresa]
        resumos = ler_resumos(id_empresa, hoje)
        painel = montar_painel(resumos, terminais, hospitais, catalogo, limites, hoje)
        salvar_painel(id_empresa, painel)

    return {"statusCode": 200, "body": f"{len(alterados)} dia(s) atualizado(s)"}
