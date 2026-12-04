
import csv
import json
import logging
import os
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from io import StringIO

import boto3
import mysql.connector

# ---------------------------------------------------------------------
# CONFIGURACAO
# ---------------------------------------------------------------------

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger(__name__)

NOME_BUCKET = os.environ["NOME_BUCKET"]
PREFIXO_SILVER = os.getenv("PREFIXO_SILVER", "bucket-silver/")
PREFIXO_GOLD = os.getenv("PREFIXO_GOLD", "bucket-gold/")

JANELA_MINUTOS = 60
INTERVALO_GRAFICO_MINUTOS = 1
PONTOS_GRAFICO = 12

# Um arquivo Silver mais antigo que esse limite nao e considerado recente.
MAX_IDADE_DADOS_MINUTOS = int(
    os.getenv("MAX_IDADE_DADOS_MINUTOS", "999999")
)

# Busca arquivos suficientes para montar a janela de 1 hora.
HORAS_BUSCA_S3 = int(os.getenv("HORAS_BUSCA_S3", "2"))

s3 = boto3.client("s3")

COLUNAS_SILVER = {
    "id_empresa", "id_hospital", "mac", "horario", "componente",
    "valor", "limite_min", "limite_max", "status"
}

logger.info(
    "CONFIG | MAX_IDADE_DADOS_MINUTOS=%s | HORAS_BUSCA_S3=%s | PONTOS_GRAFICO=%s",
    MAX_IDADE_DADOS_MINUTOS,
    HORAS_BUSCA_S3,
    PONTOS_GRAFICO
)


# ---------------------------------------------------------------------
# FUNCOES AUXILIARES
# ---------------------------------------------------------------------

def normalizar_mac(mac):
    """Remove separadores para comparar o MAC da Silver com o do MySQL."""
    return re.sub(r"[^A-Fa-f0-9]", "", str(mac or "")).upper()


def converter_data(valor):
    """Converte formatos ISO e formatos comuns de data/hora da Silver."""
    texto = str(valor or "").strip()
    if not texto:
        return None

    try:
        data = datetime.fromisoformat(texto.replace("Z", "+00:00"))
    except ValueError:
        formatos = (
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d %H:%M:%S.%f",
            "%d/%m/%Y %H:%M:%S",
            "%d/%m/%Y %H:%M:%S.%f",
        )

        data = None

        for formato in formatos:
            try:
                data = datetime.strptime(texto, formato)
                break
            except ValueError:
                continue

        if data is None:
            return None

    # Padroniza datas com fuso para UTC sem tzinfo.
    if data.tzinfo is not None:
        data = data.astimezone(timezone.utc).replace(tzinfo=None)

    return data


def converter_numero(valor):
    if valor is None or str(valor).strip() == "":
        return None

    try:
        return float(str(valor).strip().replace(",", "."))
    except (TypeError, ValueError):
        return None


def numero_json(valor):
    if valor is None:
        return None

    numero = float(valor)

    if numero.is_integer():
        return int(numero)

    return round(numero, 2)


def formatar_valor(valor, unidade):
    valor = numero_json(valor)

    if valor is None:
        return "—"

    return f"{valor} {unidade}".strip()


def bucket_por_minuto(data):
    """Agrupa uma captura dentro do minuto correspondente."""
    return data.replace(second=0, microsecond=0)


# ---------------------------------------------------------------------
# MYSQL: CONFIGURACOES ATIVAS DOS TERMINAIS E COMPONENTES
# ---------------------------------------------------------------------

def buscar_configuracoes():
    logger.info("Tentando conectar ao MySQL")

    conexao = mysql.connector.connect(
        host=os.environ["DB_HOST"],
        port=int(os.getenv("DB_PORT", "3306")),
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        database=os.environ["DB_DATABASE"],
        connection_timeout=10,
    )

    logger.info("Conexão com MySQL estabelecida")

    sql = """
        SELECT
            e.id AS id_terminal,
            e.mac_address AS mac,
            e.fk_empresa AS id_empresa,
            e.fk_hospital AS id_hospital,
            h.nome AS nome_hospital,
            cm.identificador,
            cm.nome AS nome_componente,
            cm.tipo_valor AS unidade,
            ec.limite_max
        FROM equipamento e
        INNER JOIN hospital h
            ON h.id = e.fk_hospital
        INNER JOIN equip_comp ec
            ON ec.fk_equipamento = e.id
        INNER JOIN componente_monitorado cm
            ON cm.id = ec.fk_componente
        WHERE LOWER(ec.situacao) = 'ativo'
        ORDER BY e.id, cm.id
    """

    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute(sql)
        linhas = cursor.fetchall()
        cursor.close()

    finally:
        conexao.close()

    terminais = {}

    for linha in linhas:
        mac_chave = normalizar_mac(linha["mac"])

        terminal = terminais.setdefault(mac_chave, {
            "id_terminal": int(linha["id_terminal"]),
            "id_empresa": int(linha["id_empresa"]),
            "id_hospital": int(linha["id_hospital"]),
            "mac": linha["mac"],
            "nome_hospital": linha["nome_hospital"] or f"Hospital {linha['id_hospital']}",
            "componentes": {},
        })

        terminal["componentes"][linha["identificador"]] = {
            "nome": linha["nome_componente"],
            "unidade": linha["unidade"],
            "limite_max": (
                float(linha["limite_max"])
                if linha["limite_max"] is not None
                else None
            ),
        }

    logger.info(
        "Configuracoes ativas encontradas: %s terminais",
        len(terminais)
    )

    return terminais


# ---------------------------------------------------------------------
# S3 SILVER: CARREGA OS CSVs RECENTES
# ---------------------------------------------------------------------

def carregar_silver(terminais):
    logger.info("Iniciando leitura do S3")

    agora_utc = datetime.now(timezone.utc)
    corte_busca = agora_utc - timedelta(hours=HORAS_BUSCA_S3)

    # MAC normalizado -> {linhas, ultima_modificacao_s3}
    dados_por_mac = defaultdict(
        lambda: {
            "linhas": [],
            "ultima_modificacao_s3": None
        }
    )

    paginas = s3.get_paginator("list_objects_v2").paginate(
        Bucket=NOME_BUCKET,
        Prefix=PREFIXO_SILVER,
    )

    logger.info("Leitura do S3 iniciada")

    for pagina in paginas:
        for objeto in pagina.get("Contents", []):
            chave = objeto["Key"]

            if not chave.lower().endswith(".csv"):
                continue

            if objeto["LastModified"] < corte_busca:
                continue

            try:
                corpo = s3.get_object(
                    Bucket=NOME_BUCKET,
                    Key=chave
                )["Body"].read()

                conteudo = corpo.decode("utf-8-sig")

                leitor = csv.DictReader(
                    StringIO(conteudo),
                    delimiter=";"
                )

                if (
                    not leitor.fieldnames
                    or not COLUNAS_SILVER.issubset(set(leitor.fieldnames))
                ):
                    logger.warning(
                        "CSV ignorado por nao possuir as colunas Silver esperadas: %s",
                        chave
                    )
                    continue

                macs_do_arquivo = set()

                for linha in leitor:
                    mac = normalizar_mac(linha.get("mac"))

                    if mac not in terminais:
                        continue

                    macs_do_arquivo.add(mac)

                    identificador = str(
                        linha.get("componente", "")
                    ).strip()

                    if identificador not in terminais[mac]["componentes"]:
                        continue

                    horario = converter_data(linha.get("horario"))
                    valor = converter_numero(linha.get("valor"))

                    if horario is None or valor is None:
                        continue

                    dados_por_mac[mac]["linhas"].append({
                        "horario": horario,
                        "componente": identificador,
                        "valor": valor,
                        "status": str(
                            linha.get("status", "")
                        ).strip(),
                    })

                ultima_modificacao = objeto["LastModified"]

                # Associa a modificacao do arquivo aos MACs encontrados nele.
                for mac_arquivo in macs_do_arquivo:
                    anterior = dados_por_mac[mac_arquivo][
                        "ultima_modificacao_s3"
                    ]

                    if (
                        anterior is None
                        or ultima_modificacao > anterior
                    ):
                        dados_por_mac[mac_arquivo][
                            "ultima_modificacao_s3"
                        ] = ultima_modificacao

            except Exception:
                logger.exception(
                    "Falha ao ler arquivo Silver: %s",
                    chave
                )

    return dados_por_mac


# ---------------------------------------------------------------------
# CALCULO: ULTIMAS 12 CAPTURAS POR MINUTO
# ---------------------------------------------------------------------

def montar_json_terminal(terminal, linhas):
    if not linhas:
        return None

    ultima_captura_terminal = max(
        linha["horario"] for linha in linhas
    )

    inicio_janela = (
        ultima_captura_terminal
        - timedelta(minutes=JANELA_MINUTOS)
    )

    linhas_janela = [
        linha
        for linha in linhas
        if inicio_janela <= linha["horario"] <= ultima_captura_terminal
    ]

    componentes_json = []

    por_componente = defaultdict(list)

    for linha in linhas_janela:
        por_componente[linha["componente"]].append(linha)

    # Considera somente componentes ativos que possuem capturas.
    for identificador, configuracao in terminal["componentes"].items():

        capturas = por_componente.get(identificador, [])

        if not capturas:
            continue

        capturas.sort(key=lambda item: item["horario"])

        # -------------------------------------------------------------
        # AGRUPAMENTO POR MINUTO
        # -------------------------------------------------------------

        buckets = defaultdict(list)

        for item in capturas:
            minuto = bucket_por_minuto(item["horario"])
            buckets[minuto].append(item["valor"])

        logger.info(
            "DEBUG componente=%s | capturas_brutas=%s | minutos_distintos=%s",
            identificador,
            len(capturas),
            len(buckets)
        )

        logger.info(
            "DEBUG horarios encontrados: %s",
            [
                horario.strftime("%H:%M")
                for horario in sorted(buckets.keys())
            ]
        )

        # -------------------------------------------------------------
        # SELECAO DOS 12 MINUTOS MAIS RECENTES
        # -------------------------------------------------------------

        buckets_ordenados = sorted(
            buckets.items()
        )[-PONTOS_GRAFICO:]

        # Cada ponto representa a media das capturas daquele minuto.
        valores_grafico = [
            sum(valores) / len(valores)
            for _, valores in buckets_ordenados
        ]

        horarios_grafico = [
            horario.strftime("%H:%M")
            for horario, _ in buckets_ordenados
        ]

        logger.info(
            "DEBUG horarios enviados ao Gold: %s",
            horarios_grafico
        )

        # -------------------------------------------------------------
        # ESTATISTICAS DOS PONTOS DO GRAFICO
        # -------------------------------------------------------------

        media = sum(valores_grafico) / len(valores_grafico)
        maior = max(valores_grafico)
        menor = min(valores_grafico)

        quantidade_pontos = len(valores_grafico)

        # Ultima captura individual do componente.
        ultima = capturas[-1]

        # -------------------------------------------------------------
        # ALERTAS NAS CAPTURAS DOS MINUTOS SELECIONADOS
        # -------------------------------------------------------------

        horarios_selecionados = {
            horario
            for horario, _ in buckets_ordenados
        }

        capturas_selecionadas = [
            item
            for item in capturas
            if bucket_por_minuto(item["horario"]) in horarios_selecionados
        ]

        alertas = [
            item
            for item in capturas_selecionadas
            if item["status"].strip().casefold() == "alerta"
        ]

        # -------------------------------------------------------------
        # INFORMACOES DO COMPONENTE
        # -------------------------------------------------------------

        limite_max = configuracao["limite_max"]
        unidade = configuracao["unidade"] or ""
        nome = configuracao["nome"] or identificador

        componentes_json.append({
            "id": identificador,
            "nome": nome,
            "unidade": unidade,

            # Valor da ultima captura individual.
            "valor": numero_json(ultima["valor"]),

            "limite": numero_json(limite_max),

            "alertas": len(alertas),

            "saudavel": len(alertas) == 0,

            "primeiroAlerta": (
                min(
                    (item["horario"] for item in alertas),
                    default=None
                ).strftime("%H:%M")
                if alertas else "—"
            ),

            "ultimoAlerta": (
                max(
                    (item["horario"] for item in alertas),
                    default=None
                ).strftime("%H:%M")
                if alertas else "—"
            ),

            "eixoY": (
                f"{nome} ({unidade})"
                if unidade else nome
            ),

            # Dados que serao utilizados pelo grafico.
            "capturas": [
                numero_json(valor)
                for valor in valores_grafico
            ],

            "horarios": horarios_grafico,

            # Estatisticas calculadas sobre os mesmos pontos do grafico.
            "info": [
                formatar_valor(media, unidade),
                formatar_valor(maior, unidade),
                formatar_valor(menor, unidade),
            ],

            "infoLabels": [
                f"Média ({quantidade_pontos} pontos)",
                f"Máximo ({quantidade_pontos} pontos)",
                f"Mínimo ({quantidade_pontos} pontos)",
            ],
        })

    if not componentes_json:
        return None

    return {
        "nome": f"Terminal {terminal['id_terminal']}",
        "hospital": terminal["nome_hospital"],
        "ultimaCaptura": ultima_captura_terminal.strftime("%H:%M"),
        "componentes": componentes_json,
    }


# ---------------------------------------------------------------------
# S3 GOLD: UM JSON POR TERMINAL
# ---------------------------------------------------------------------

def salvar_gold(terminal, resumo):
    chave = (
        f"{PREFIXO_GOLD.rstrip('/')}/"
        f"empresa_{terminal['id_empresa']}/"
        f"terminal_{terminal['id_terminal']}.json"
    )

    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=chave,
        Body=json.dumps(
            resumo,
            ensure_ascii=False,
            allow_nan=False
        ).encode("utf-8"),
        ContentType="application/json; charset=utf-8",
    )

    logger.info(
        "Gold atualizado: s3://%s/%s",
        NOME_BUCKET,
        chave
    )


# ---------------------------------------------------------------------
# HANDLER DA LAMBDA
# ---------------------------------------------------------------------

def lambda_handler(event, context):
    logger.info("Inicio do ETL Silver -> Gold")

    terminais = buscar_configuracoes()
    dados_por_mac = carregar_silver(terminais)

    agora_utc = datetime.now(timezone.utc)

    atualizados = 0
    ignorados_sem_dados = 0
    ignorados_dados_antigos = 0

    for mac, terminal in terminais.items():

        dados = dados_por_mac.get(mac)

        if not dados or not dados["linhas"]:
            ignorados_sem_dados += 1

            logger.info(
                "Terminal %s sem capturas Silver; Gold anterior sera mantido",
                terminal["id_terminal"],
            )

            continue

        ultima_modificacao = dados["ultima_modificacao_s3"]

        if ultima_modificacao is None:
            ignorados_sem_dados += 1
            continue

        idade_minutos = (
            agora_utc - ultima_modificacao
        ).total_seconds() / 60

        logger.info(
            "DEBUG | Agora UTC: %s | Ultima modificacao S3: %s | Idade: %.2f minutos | Limite: %s",
            agora_utc,
            ultima_modificacao,
            idade_minutos,
            MAX_IDADE_DADOS_MINUTOS
        )

        if idade_minutos > MAX_IDADE_DADOS_MINUTOS:
            ignorados_dados_antigos += 1

            logger.info(
                "Terminal %s ignorado: ultimo arquivo Silver tem %.1f minutos; Gold anterior sera mantido",
                terminal["id_terminal"],
                idade_minutos,
            )

            continue

        resumo = montar_json_terminal(
            terminal,
            dados["linhas"]
        )

        if resumo is None:
            ignorados_sem_dados += 1

            logger.info(
                "Terminal %s sem componentes ativos com captura; Gold anterior sera mantido",
                terminal["id_terminal"],
            )

            continue

        try:
            salvar_gold(terminal, resumo)
            atualizados += 1

        except Exception:
            logger.exception(
                "Falha ao salvar Gold do terminal %s",
                terminal["id_terminal"]
            )

    resultado = {
        "terminaisConfigurados": len(terminais),
        "goldAtualizados": atualizados,
        "ignoradosSemDados": ignorados_sem_dados,
        "ignoradosDadosAntigos": ignorados_dados_antigos,
    }

    logger.info("ETL finalizado: %s", resultado)

    return resultado
