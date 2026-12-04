import os
import random
import re
from io import BytesIO
from pathlib import Path

import boto3
import mysql.connector
import pandas as pd
from dotenv import load_dotenv

BASE = Path(__file__).resolve().parents[2]
load_dotenv(BASE / ".env")
NOME_BUCKET = os.getenv("NOME_BUCKET")
s3 = boto3.client("s3")

ID_EMPRESA = 1
MIN_HOSPITAIS = 6
DATA_CORTE = pd.Timestamp("2026-12-04")
JANELA_RECENTE = pd.Timedelta(days=7)
SILVER_JIRA = "bucket-silver/jira/chamados_jira.csv"
SILVER_DEMO = "bucket-silver/jira/dados_simulados.csv"
ETAPAS = ("SLA 1", "SLA 2", "SLA 3")
INTERVALOS = {
    "SLA 1": ("data_abertura_teste", "data_alocacao_teste"),
    "SLA 2": ("data_alocacao_teste", "data_inicio_atendimento_teste"),
    "SLA 3": ("data_inicio_atendimento_teste", "data_conclusao_teste"),
    "SLA 4": ("data_abertura_teste", "data_conclusao_teste"),
}

# As dez primeiras colunas são as mesmas que a Gold financeira já lê.
COLUNAS = [
    "id_empresa", "id_hospital", "hospital", "mac", "mes", "sla", "situacao_sla",
    "sla_quebrada", "prejuizo", "origem", "id_ocorrencia", "arquivo_captura",
    "horario_captura", "componente", "valor_capturado", "limite_componente_min",
    "limite_componente_max", "id_contrato", "limite_sla_min", "tempo_teste_min",
    "multa_quebra", "multa_hora", "id_chamado_vinculado", "data_abertura_teste",
    "data_alocacao_teste", "data_inicio_atendimento_teste", "data_conclusao_teste"
]


def buscar_cadastro():
    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"), user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"), database=os.getenv("DB_DATABASE")
    )
    cursor = conexao.cursor(dictionary=True)
    equipamentos = {}
    regras = {}
    try:
        cursor.execute("""
            SELECT e.mac_address AS mac, h.id AS id_hospital, h.nome AS hospital,
                   cm.identificador, ec.limite_min, ec.limite_max
            FROM equipamento e JOIN hospital h ON h.id = e.fk_hospital
            JOIN equip_comp ec ON ec.fk_equipamento = e.id
            JOIN componente_monitorado cm ON cm.id = ec.fk_componente
            WHERE e.fk_empresa = %s AND e.mac_address LIKE %s AND ec.situacao = 'ativo'
        """, (ID_EMPRESA, "02:00:00:00:%"))
        for linha in cursor.fetchall():
            mac = linha["mac"].upper()
            if mac not in equipamentos:
                equipamentos[mac] = {"id_hospital": linha["id_hospital"],
                                     "hospital": linha["hospital"], "componentes": {}}
            equipamentos[mac]["componentes"][linha["identificador"]] = linha

        cursor.execute("""
            SELECT DISTINCT c.id AS id_contrato, c.fk_hospital AS id_hospital,
                   c.data_inicio, c.data_fim, r.tipo AS sla, r.limite, r.unidade,
                   r.multa_quebra, r.multa_hora
            FROM sla_contrato c JOIN sla_regra r ON r.fk_contrato = c.id
            WHERE c.fk_empresa = %s
        """, (ID_EMPRESA,))
        for regra in cursor.fetchall():
            if regra["sla"] in INTERVALOS:
                regras.setdefault(regra["id_hospital"], []).append(regra)
    finally:
        cursor.close()
        conexao.close()
    return equipamentos, regras


def detectar_alertas(dados, caminho, mac, equipamento, inicio, agora):
    # Cada CSV é uma janela de cinco leituras do mesmo terminal.
    if len(dados) != 5 or not dados["mac"].fillna("").str.upper().eq(mac).all():
        raise ValueError(f"Lote de capturas inválido: {caminho}")
    dados["horario"] = pd.to_datetime(dados["horario"], format="mixed")
    dados = dados[
        (dados["horario"] >= inicio)
        & (dados["horario"] <= agora)
        & (dados["horario"] < DATA_CORTE)
    ].sort_values("horario")
    ocorrencias = []
    for componente, limites in equipamento["componentes"].items():
        if componente not in dados:
            continue
        minimo = limites["limite_min"]
        maximo = limites["limite_max"]
        for _, linha in dados.iterrows():
            valor = linha[componente]
            if pd.isna(valor):
                continue
            abaixo = minimo is not None and valor < float(minimo)
            acima = maximo is not None and valor > float(maximo)
            if abaixo or acima:
                horario = linha["horario"]
                ocorrencias.append({
                    "id_ocorrencia": f"{mac}/{componente}/{horario.isoformat()}",
                    "arquivo_captura": caminho,
                    "id_empresa": ID_EMPRESA, "id_hospital": equipamento["id_hospital"],
                    "hospital": equipamento["hospital"], "mac": mac, "componente": componente,
                    "horario_captura": horario, "valor_capturado": valor,
                    "limite_componente_min": minimo, "limite_componente_max": maximo
                })
                break  # Quatro leituras altas seguidas não são quatro incidentes.
    return ocorrencias


def lote_da_versao_anterior(dados, caminho, mac):
    # O mock antigo nomeava pela PRIMEIRA leitura, em segundo inteiro.
    # O collector real nomeia após a última. Não aceitamos apenas o prefixo MAC.
    if len(dados) != 5 or list(dados.columns[:2]) != ["mac", "horario"]:
        return False
    if not dados["mac"].fillna("").str.upper().eq(mac).all():
        return False
    horarios = pd.to_datetime(dados["horario"], errors="coerce")
    primeiro = horarios.iloc[0]
    if pd.isna(primeiro) or primeiro != primeiro.floor("s"):
        return False
    esperado = primeiro.strftime(f"bucket-bronze/%Y/%m/%d/{ID_EMPRESA}-{mac}-%d-%m-%y_%H-%M-%S-%f.csv")
    return (caminho.lower() == esperado.lower()
            and horarios.diff().iloc[1:].eq(pd.Timedelta(seconds=2)).all())


def ler_ocorrencias(equipamentos, agora):
    meses = pd.period_range(
    end=DATA_CORTE.strftime("%Y-%m"),
    periods=6,
    freq="M"
)
    paginador = s3.get_paginator("list_objects_v2")
    ocorrencias = {}
    arquivos_lidos = 0
    anteriores = 0
    for mes in meses:
        prefixo = mes.strftime("bucket-bronze/%Y/%m/")
        for pagina in paginador.paginate(Bucket=NOME_BUCKET, Prefix=prefixo):
            for objeto in pagina.get("Contents", []):
                caminho = objeto["Key"]
                nome = caminho.rsplit("/", 1)[-1]
                if not nome.startswith(f"{ID_EMPRESA}-02:00:00:00:") or not nome.endswith(".csv"):
                    continue
                mac = nome.split("-")[1].upper()
                if mac not in equipamentos:
                    continue
                resposta = s3.get_object(Bucket=NOME_BUCKET, Key=caminho)
                with resposta["Body"] as corpo:
                    origem = resposta["Metadata"].get("origem")
                    if origem not in (None, "metrics_collector_mocado"):
                        continue
                    dados = pd.read_csv(BytesIO(corpo.read()), sep=";")
                if origem is None:
                    if not lote_da_versao_anterior(dados, caminho, mac):
                        continue
                    anteriores += 1
                arquivos_lidos += 1
                alertas = detectar_alertas(dados, caminho, mac, equipamentos[mac],
                                           meses[0].start_time, agora)
                for alerta in alertas:
                    referencia = alerta["id_ocorrencia"]
                    if referencia not in ocorrencias:
                        alerta["nomes_csv"] = []
                        ocorrencias[referencia] = alerta
                    ocorrencias[referencia]["nomes_csv"].append(nome.lower())
    print("CSVs de teste lidos:", arquivos_lidos, "| Ocorrências:", len(ocorrencias))
    print("Desses CSVs, reconhecidos pelo formato do mock anterior:", anteriores)
    return ocorrencias


def ler_chamados():
    # Apenas a Silver atual. Os snapshots de histórico repetem os chamados.
    try:
        resposta = s3.get_object(Bucket=NOME_BUCKET, Key=SILVER_JIRA)
    except s3.exceptions.NoSuchKey:
        print("Silver do Jira ainda não existe; nenhum vínculo disponível.")
        return pd.DataFrame()
    with resposta["Body"] as corpo:
        return pd.read_csv(BytesIO(corpo.read()), sep=";", dtype=str).drop_duplicates("id_chamado")


def identificar_vinculos(ocorrencias, chamados):
    por_arquivo = {}
    for referencia, alerta in ocorrencias.items():
        for nome in alerta["nomes_csv"]:
            por_arquivo.setdefault(nome, []).append(referencia)

    vinculos = {}
    ambiguas = set()
    for chamado in chamados.itertuples(index=False):
        # MAC, componente e data de abertura NÃO identificam uma captura.
        # Aceita o nome exato do CSV, com #identificador se houver vários alertas.
        citacoes = re.findall(r"[\w:.#-]+", str(chamado.descricao))
        candidatas = set()
        for citacao in citacoes:
            nome, separador, componente = citacao.lower().rstrip(".").partition("#")
            for referencia in por_arquivo.get(nome, []):
                alerta = ocorrencias[referencia]
                if alerta["mac"] != str(chamado.mac).upper():
                    continue
                if not separador or alerta["componente"].lower() == componente:
                    candidatas.add(referencia)
        if len(candidatas) == 1:
            referencia = candidatas.pop()
            if referencia in vinculos:
                ambiguas.add(referencia)  # Dois chamados citando o mesmo alerta.
            vinculos[referencia] = chamado.id_chamado
        else:
            ambiguas.update(candidatas)
    return vinculos, ambiguas


def regras_vigentes(regras, dia):
    vigentes = {}
    contratos = set()
    for regra in regras:
        inicio = pd.Timestamp(regra["data_inicio"]).date()
        fim = pd.Timestamp(regra["data_fim"]).date()
        if pd.isna(inicio) or pd.isna(fim) or not inicio <= dia <= fim:
            continue
        sla = regra["sla"]
        contratos.add(regra["id_contrato"])
        if sla in vigentes or len(contratos) > 1:
            raise ValueError(f"Contrato ou regra ambígua em {dia}, hospital {regra['id_hospital']}.")
        vigentes[sla] = regra
    return vigentes


def limite_em_minutos(regra):
    unidade = str(regra["unidade"]).strip().lower()
    limite = float(regra["limite"])
    if unidade in ("hora", "horas", "h"):
        limite *= 60
    elif unidade not in ("minuto", "minutos", "min"):
        raise ValueError(f"Unidade de SLA desconhecida: {unidade}")
    if limite < 0:
        raise ValueError(f"Limite de SLA negativo no contrato {regra['id_contrato']}.")
    return limite


def simular_datas(alerta, limites, agora, pendente):
    abertura = alerta["horario_captura"]
    datas = {"data_abertura_teste": abertura}
    sorteio = random.Random(alerta["id_ocorrencia"])
    risco_hospital = random.Random(
    f"hospital-{alerta['id_hospital']}"
    ).uniform(0.01, 0.08)

    variacao_mes = random.Random(
        f"mes-{abertura:%Y-%m}"
    ).uniform(-0.01, 0.02)
    variacao_mes = random.Random(f"mes-{abertura:%Y-%m}").uniform(-0.12, 0.12)
    etapa_em_espera = sorteio.choice(ETAPAS) if pendente else None
    janela = min(agora - abertura, JANELA_RECENTE)

    sla_critica = random.Random(
    f"critica-{alerta['id_hospital']}-{abertura:%Y-%m}"
    ).choice(ETAPAS)

    for indice, sla in enumerate(ETAPAS):
        if sla == etapa_em_espera:
            break
        referencia = limites[sla]
        probabilidade = risco_hospital + variacao_mes

        if sla == sla_critica:
            probabilidade *= 2
        else:
            probabilidade *= 0.4

        if sorteio.random() < probabilidade:
            minutos = max(referencia, 1) * sorteio.uniform(1.01, 1.20)
        else:
            referencia = min(
                referencia,
                limites["SLA 4"] / len(ETAPAS)
            )

            minutos = referencia * sorteio.uniform(0.15, 0.65)
        duracao = pd.Timedelta(seconds=max(1, round(minutos * 60)))
        if not pendente:
            # Reserva tempo para concluir as etapas restantes antes do corte.
            duracao = min(duracao, janela // (len(ETAPAS) - indice))
            if duracao <= pd.Timedelta(0):
                raise ValueError(f"Sem tempo para concluir o ciclo de {alerta['id_ocorrencia']}.")
        if duracao > janela:
            break

        inicio, fim = INTERVALOS[sla]
        datas[fim] = datas[inicio] + duracao
        janela -= duracao
    return datas


def calcular_sla_teste(datas, regra, limite, agora):
    sla = regra["sla"]
    inicio, fim = INTERVALOS[sla]
    if inicio not in datas:
        return None  # O relógio deste SLA ainda não começou.

    minutos = (datas.get(fim, agora) - datas[inicio]).total_seconds() / 60
    concluida = fim in datas
    # Na Gold, só um intervalo encerrado pode gerar multa.
    quebrada = concluida and minutos > limite
    fixa = float(regra["multa_quebra"] or 0)
    por_hora = float(regra["multa_hora"] or 0)
    prejuizo = 0
    situacao = "Em andamento"
    if concluida:
        situacao = "Cumprida"
    if quebrada:
        situacao = "Quebrada"
        prejuizo = round(fixa + (minutos - limite) / 60 * por_hora, 2)

    return {
        "mes": datas["data_abertura_teste"].strftime("%Y-%m"), "sla": sla,
        "origem": "Simulado", "tempo_teste_min": minutos,
        "id_contrato": regra["id_contrato"], "limite_sla_min": limite,
        "multa_quebra": fixa, "multa_hora": por_hora, "situacao_sla": situacao,
        "sla_quebrada": quebrada, "prejuizo": prejuizo
    }


def simular_ocorrencias(ocorrencias, regras, chamados, agora):
    vinculos, ambiguas = identificar_vinculos(ocorrencias, chamados)
    resolvidos = set()
    if not chamados.empty:
        resolvidos = set(chamados.loc[chamados["data_resolucao"].notna(), "id_chamado"])
    elegiveis = []
    sem_regra = 0
    somente_reais = 0
    for referencia, alerta in ocorrencias.items():
        if referencia in ambiguas:
            continue
        if vinculos.get(referencia) in resolvidos:
            somente_reais += 1
            continue  # O ciclo inteiro fica com a fonte real.
        dia = alerta["horario_captura"].date()
        vigentes = regras_vigentes(regras.get(alerta["id_hospital"], []), dia)
        if vigentes.keys() != INTERVALOS.keys():
            sem_regra += 1
            continue
        elegiveis.append((alerta, vigentes))

    corte = max(
    DATA_CORTE.to_period("M").start_time,
    DATA_CORTE - JANELA_RECENTE
)
    recentes = sorted((a["horario_captura"], a["id_ocorrencia"]) for a, _ in elegiveis
                      if a["horario_captura"] >= corte)
    # Reserva os 20% mais recentes da janela (ao menos um, se houver).
    quantidade = max(1, len(recentes) // 5)
    pendentes = {referencia for _, referencia in recentes[-quantidade:]}
    dados = []
    for alerta, vigentes in elegiveis:
        referencia = alerta["id_ocorrencia"]
        limites = {sla: limite_em_minutos(regra) for sla, regra in vigentes.items()}
        datas = simular_datas(alerta, limites, agora, referencia in pendentes)
        for sla, regra in vigentes.items():
            avaliacao = calcular_sla_teste(datas, regra, limites[sla], agora)
            if avaliacao is not None:
                dados.append({**alerta, **datas, **avaliacao,
                              "id_chamado_vinculado": vinculos.get(referencia)})
    print("Vínculos únicos:", len(set(vinculos) - ambiguas), "| Ocorrências ambíguas:", len(ambiguas))
    print("Somente reais (vínculo resolvido):", somente_reais, "| Sem as quatro regras vigentes:", sem_regra)
    return pd.DataFrame(dados, columns=COLUNAS)


def validar_cobertura(df, equipamentos):
    hospitais = {e["id_hospital"]: e["hospital"] for e in equipamentos.values()}
    problemas = []
    if len(hospitais) < MIN_HOSPITAIS:
        problemas.append(f"apenas {len(hospitais)} de {MIN_HOSPITAIS} hospitais com equipamento de teste ativo")
    for codigo, nome in hospitais.items():
        linhas = df[df["id_hospital"] == codigo]
        meses = sorted(linhas["mes"].unique())
        avaliadas = linhas[linhas["situacao_sla"] != "Em andamento"]
        print(f"{nome}: {linhas['id_ocorrencia'].nunique()} ocorrências | meses: {', '.join(meses)} | "
              f"quebras: {avaliadas['sla_quebrada'].sum()} | prejuízo: {linhas['prejuizo'].sum():.2f}")
        if len(meses) < 3:  # Mínimo da regressão na Gold.
            problemas.append(f"{nome}: {len(meses)} de 3 meses necessários para a previsão")
        faltantes = INTERVALOS.keys() - set(avaliadas["sla"])
        if faltantes:
            problemas.append(f"{nome}: sem avaliação encerrada de {', '.join(sorted(faltantes))}")
    if problemas:
        raise ValueError("Cobertura insuficiente da simulação: " + "; ".join(problemas))


def gerar_dados():
    agora = pd.Timestamp.now(tz="America/Sao_Paulo").tz_localize(None)
    equipamentos, regras = buscar_cadastro()
    ocorrencias = ler_ocorrencias(equipamentos, agora)
    df = simular_ocorrencias(ocorrencias, regras, ler_chamados(), agora)
    validar_cobertura(df, equipamentos)
    return df


def transformar():
    df = gerar_dados()

    print("\nPREJUÍZO POR SLA:")
    print(df.groupby("sla")["prejuizo"].sum())

    print("\nQUANTIDADE DE QUEBRAS POR SLA:")
    print(df.groupby("sla")["sla_quebrada"].sum())

    print("\nPREJUÍZO POR HOSPITAL E SLA:")
    print(df.groupby(["hospital", "sla"])["prejuizo"].sum())

    # restante do código permanece igual
    s3.put_object(
        Bucket=NOME_BUCKET, Key=SILVER_DEMO,
        Body=df.to_csv(index=False, sep=";").encode("utf-8"), ContentType="text/csv"
    )
    print("Avaliações de teste:", len(df), "| Prejuízo simulado:", round(df["prejuizo"].sum(), 2))
    print("Caminho:", SILVER_DEMO)


if __name__ == "__main__":
    transformar()
