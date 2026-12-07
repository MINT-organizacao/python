import pandas as pd
import random
import boto3
import mysql.connector
import os

from datetime import datetime, timedelta
from decimal import Decimal
from math import ceil, floor
from zoneinfo import ZoneInfo
from dotenv import load_dotenv

load_dotenv()

NOME_BUCKET = os.getenv("NOME_BUCKET")

ID_EMPRESA = 1
MESES = 6

DATA_CORTE = datetime(2026, 12, 4)

MAX_ARQUIVOS = 1080
ARQUIVOS_POR_MES = 10
CAPTURAS_POR_ARQUIVO = 5

s3_client = boto3.client(
    "s3",
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    aws_session_token=os.getenv("AWS_SESSION_TOKEN"),
    region_name=os.getenv("AWS_DEFAULT_REGION")
)


def buscar_equipamentos():

    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE")
    )

    cursor = conexao.cursor(dictionary=True)

    # Inclui na verificação até hospitais que só tenham máquina real.
    cursor.execute("""
        SELECT DISTINCT h.id FROM hospital h
        JOIN equipamento e ON e.fk_hospital = h.id
        WHERE e.fk_empresa = %s
    """, (ID_EMPRESA,))
    hospitais = [linha["id"] for linha in cursor.fetchall()]

    # Busca apenas os equipamentos simulados
    cursor.execute("""
        SELECT
            id,
            fk_empresa,
            fk_hospital,
            mac_address
        FROM equipamento
        WHERE fk_empresa = %s
        AND fk_hospital IS NOT NULL AND mac_address LIKE %s
        ORDER BY id
    """, (ID_EMPRESA, "02:00:00:00:%"))

    equipamentos = cursor.fetchall()

    # Busca os componentes ativos de cada equipamento
    for equipamento in equipamentos:

        cursor.execute("""
            SELECT
                cm.identificador,
                ec.limite_min,
                ec.limite_max
            FROM componente_monitorado cm
            JOIN equip_comp ec
                ON cm.id = ec.fk_componente
            WHERE ec.fk_equipamento = %s
            AND ec.situacao = 'ativo'
            ORDER BY cm.id
        """, (equipamento["id"],))

        equipamento["componentes"] = cursor.fetchall()

    cursor.close()
    conexao.close()

    return hospitais, equipamentos


def preparar_faixas(componente):
    # Sorteamos em centésimos (ou inteiros para processos) para não
    # arredondar um alerta de volta para dentro do limite.
    identificador = componente["identificador"]
    escala = 1 if identificador == "processos_cpu" else 100
    minimo = componente["limite_min"]
    maximo = componente["limite_max"]
    inicio = max(0, ceil(Decimal(str(minimo or 0)) * escala))
    maximo_inteiro = floor(Decimal(str(maximo or 0)) * escala)
    teto = max(100 * escala, 2 * inicio, 2 * maximo_inteiro)
    if identificador.endswith("_pct"):
        teto = 100 * escala
    fim = teto if maximo is None else min(teto, maximo_inteiro)
    if fim < inicio:
        raise ValueError(f"Sem faixa normal representável para {identificador}: {minimo} a {maximo}")

    componente["escala"] = escala
    componente["normal"] = (inicio, fim)
    componente["alerta"] = None
    if maximo is not None and fim < teto:
        componente["alerta"] = (fim + 1, min(teto, fim + max(escala, fim // 3)))
    elif inicio > 0:
        componente["alerta"] = (0, inicio - 1)


def gerar_valor(componente, com_alerta):
    faixa = componente["alerta"] if com_alerta else componente["normal"]
    valor = random.randint(*faixa)
    if componente["escala"] == 1:
        return valor
    return valor / componente["escala"]


def coletar_dados(
    equipamento,
    data_captura,
    fator_hospital,
    fator_terminal,
    fator_mes,
    componente_critico,
    forcar_alerta=False
):

    lista_dados = []

    componentes = equipamento["componentes"]

    componentes_em_alerta = {}

    # Define os componentes que terao problemas
    for componente in componentes:

        identificador = componente["identificador"]

        if identificador == componente_critico:

            fator_componente = 2.5

        else:

            fator_componente = 0.6

        probabilidade = (
            0.15
            * fator_hospital
            * fator_terminal
            * fator_mes
            * fator_componente
        )

        probabilidade = min(probabilidade, 0.70)

        componentes_em_alerta[identificador] = (
            componente["alerta"] is not None and random.random() < probabilidade
        )

    # Garante alertas em todos os hospitais e meses
    if forcar_alerta:
        validos = [c for c in componentes if c["alerta"] is not None]
        acima = [c for c in validos if c["alerta"][0] > c["normal"][1]]
        escolhido = random.choice(acima or validos)
        componentes_em_alerta[escolhido["identificador"]] = True

    # Cinco capturas por arquivo
    for x in range(CAPTURAS_POR_ARQUIVO):

        horario = data_captura + timedelta(
            seconds=x * 2
        )

        dados = {
            "mac": equipamento["mac_address"],
            "horario": horario
        }

        for componente in componentes:

            identificador = componente["identificador"]

            com_alerta = componentes_em_alerta[
                identificador
            ]

            dados[identificador] = gerar_valor(
                componente,
                com_alerta and x < CAPTURAS_POR_ARQUIVO - 1  # última leitura normal
            )

        lista_dados.append(dados)

    return pd.DataFrame(lista_dados)


def salvar_dados(dados, equipamento, data_captura):

    id_empresa = equipamento["fk_empresa"]

    mac = equipamento["mac_address"]

    ano = data_captura.strftime("%Y")
    mes = data_captura.strftime("%m")
    dia = data_captura.strftime("%d")

    # Mesmo prefixo do collector real
    prefixo_s3 = f"bucket-bronze/{ano}/{mes}/{dia}"

    hora = data_captura.strftime(
        "%d-%m-%y_%H-%M-%S-%f"
    )

    # Mesmo nome de arquivo do collector real
    nome_arquivo = f"{id_empresa}-{mac}-{hora}.csv"

    caminho_s3 = f"{prefixo_s3}/{nome_arquivo}"

    # Transforma os dados em CSV na memoria
    csv_dados = dados.to_csv(
        sep=";",
        index=False,
        header=True
    )

    conteudo = csv_dados.encode("utf-8")
    # A marca de teste fica no objeto S3, não no formato do CSV.
    try:
        s3_client.put_object(
            Bucket=NOME_BUCKET, Key=caminho_s3, Body=conteudo, ContentType="text/csv",
            Metadata={"origem": "metrics_collector_mocado"}, IfNoneMatch="*"
        )
    except s3_client.exceptions.ClientError as erro:
        if erro.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
        existente = s3_client.get_object(Bucket=NOME_BUCKET, Key=caminho_s3)
        if (existente["Metadata"].get("origem") != "metrics_collector_mocado"
                or existente["Body"].read() != conteudo):
            raise ValueError(f"Objeto diferente já existe; não foi sobrescrito: {caminho_s3}")


def contar_alertas(dados, componentes):

    total = 0

    for componente in componentes:

        identificador = componente["identificador"]

        limite_min = componente["limite_min"]

        limite_max = componente["limite_max"]

        valores = dados[identificador]

        fora_limite = pd.Series(False, index=valores.index)
        if limite_max is not None:
            fora_limite = valores > float(limite_max)

        if limite_min is not None:

            fora_limite = (
                fora_limite
                | (valores < float(limite_min))
            )

        total += int(fora_limite.sum())

    return total


def sortear_datas(mes, quantidade, agora, garantir_primeira):
    inicio = mes.start_time.to_pydatetime()
    segundos_por_faixa = mes.days_in_month * 86400 // quantidade
    duracao = timedelta(seconds=(CAPTURAS_POR_ARQUIVO - 1) * 2)
    datas = []
    for indice in range(quantidade):
        # Uma janela por faixa do mês; as janelas não se sobrepõem.
        deslocamento = random.randrange(segundos_por_faixa - int(duracao.total_seconds()))
        data = inicio + timedelta(seconds=indice * segundos_por_faixa + deslocamento,
                                  microseconds=random.randint(1, 999999))
        if indice == 0 and garantir_primeira:
            data = inicio
        if data + duracao <= agora:
            datas.append(data)
    return datas


def iniciar_simulacao():

    hospitais, equipamentos = buscar_equipamentos()

    # Remove equipamentos sem componentes ativos
    equipamentos = [
        equipamento
        for equipamento in equipamentos
        if equipamento["componentes"]
    ]

    if not hospitais:
        raise ValueError("Nenhum hospital encontrado para a empresa.")

    # Reserva uma janela garantida por hospital, mesmo com muitos terminais.
    representantes = {}
    representantes_acima = {}
    for equipamento in equipamentos:
        hospital = equipamento["fk_hospital"]
        for componente in equipamento["componentes"]:
            preparar_faixas(componente)
            if componente["alerta"] is not None:
                representantes.setdefault(hospital, equipamento["id"])
                if componente["alerta"][0] > componente["normal"][1]:
                    representantes_acima.setdefault(hospital, equipamento["id"])

    sem_alerta = set(hospitais) - set(representantes)
    if sem_alerta:
        raise ValueError(f"Hospitais sem terminal simulado com limite que permita alerta: {sem_alerta}")
    if not representantes_acima:
        raise ValueError("Nenhum componente simulado permite uma leitura acima do limite máximo.")
    representantes.update(representantes_acima)
    vagas_por_mes = MAX_ARQUIVOS // MESES
    if len(hospitais) > vagas_por_mes:
        raise ValueError("Não há vagas para um CSV por hospital em cada mês.")

    agora = DATA_CORTE - timedelta(microseconds=1)

    meses = pd.period_range(
        end=agora.strftime("%Y-%m"),
        periods=MESES,
        freq="M"
    )

    if (agora - meses[-1].start_time.to_pydatetime()).total_seconds() < (CAPTURAS_POR_ARQUIVO - 1) * 2:
        raise ValueError("Ainda não cabem cinco capturas no mês atual.")

    quantidade_por_mes = min(
        ARQUIVOS_POR_MES,
        max(1, vagas_por_mes // len(equipamentos))
    )

    fatores_hospitais = {}
    fatores_terminais = {}
    componentes_criticos = {}

    # Define comportamentos diferentes por hospital
    for equipamento in equipamentos:

        id_hospital = equipamento["fk_hospital"]

        mac = equipamento["mac_address"]

        if id_hospital not in fatores_hospitais:

            sorteio = random.Random(f"hospital-{id_hospital}")
            fatores_hospitais[id_hospital] = sorteio.uniform(0.5, 2.0)

        sorteio = random.Random(mac)
        fatores_terminais[mac] = sorteio.uniform(0.5, 1.5)
        componentes_criticos[mac] = sorteio.choice(equipamento["componentes"])["identificador"]

    total_arquivos = 0
    total_capturas = 0
    total_alertas = 0

    alertas_hospitais = {}
    alertas_meses = {}
    alertas_hospital_mes = {}

    print("Iniciando simulacao historica...")
    print("Inicio:", meses[0].start_time.date())
    print("Fim:", agora.date())
    print("Hospitais:", len(fatores_hospitais))
    print("Equipamentos:", len(equipamentos))
    print("Arquivos por terminal/mes:", quantidade_por_mes)
    print("Limite de arquivos:", MAX_ARQUIVOS)

    # Percorre os seis meses
    for mes in meses:

        mes_texto = str(mes)

        print(f"\nGerando dados de {mes_texto}...")

        selecionados = equipamentos
        if len(equipamentos) > vagas_por_mes:
            selecionados = [e for e in equipamentos if e["id"] in representantes.values()]
            outros = [e for e in equipamentos if e["id"] not in representantes.values()]
            random.Random(mes_texto).shuffle(outros)
            selecionados += outros[:vagas_por_mes - len(selecionados)]

        for equipamento in selecionados:

            id_hospital = equipamento["fk_hospital"]

            mac = equipamento["mac_address"]

            fator_hospital = fatores_hospitais[
                id_hospital
            ]

            fator_terminal = fatores_terminais[mac]

            fator_mes = random.Random(f"{mes}-{id_hospital}").uniform(0.4, 1.8)

            componente_critico = componentes_criticos[
                mac
            ]

            # Sorteia ate dez datas por terminal no mes
            representante = representantes[id_hospital] == equipamento["id"]
            random.seed(f"datas-{mes}-{mac}")
            datas = sortear_datas(
                mes,
                quantidade_por_mes,
                agora, representante
            )

            for indice, data_captura in enumerate(datas):

                chave = (id_hospital, mes_texto)

                # Garante pelo menos um alerta
                # por hospital em cada mes
                forcar_alerta = representante and indice == 0
                random.seed(f"leituras-{mac}-{data_captura}")

                dados = coletar_dados(
                    equipamento,
                    data_captura,
                    fator_hospital,
                    fator_terminal,
                    fator_mes,
                    componente_critico,
                    forcar_alerta
                )

                salvar_dados(
                    dados,
                    equipamento,
                    dados["horario"].iloc[-1]  # o collector real nomeia ao terminar o lote
                )

                quantidade_alertas = contar_alertas(
                    dados,
                    equipamento["componentes"]
                )

                total_arquivos += 1
                total_capturas += len(dados)
                total_alertas += quantidade_alertas

                alertas_hospitais[id_hospital] = (
                    alertas_hospitais.get(id_hospital, 0)
                    + quantidade_alertas
                )

                alertas_meses[mes_texto] = (
                    alertas_meses.get(mes_texto, 0)
                    + quantidade_alertas
                )

                alertas_hospital_mes[chave] = (
                    alertas_hospital_mes.get(chave, 0)
                    + quantidade_alertas
                )

                print(
                    f"Arquivo {total_arquivos} | "
                    f"Hospital {id_hospital} | "
                    f"{mac} | "
                    f"Alertas: {quantidade_alertas}"
                )

    print("\n================================")
    print("SIMULACAO FINALIZADA")
    print("================================")

    print("Total de arquivos:", total_arquivos)
    print("Total de capturas:", total_capturas)
    print("Total de alertas:", total_alertas)

    print("\nALERTAS POR HOSPITAL:")

    for hospital, quantidade in alertas_hospitais.items():

        print(f"Hospital {hospital}: {quantidade}")

    print("\nALERTAS POR MES:")

    for mes, quantidade in alertas_meses.items():

        print(f"{mes}: {quantidade}")

    print("\nALERTAS POR HOSPITAL E MES:")

    for (hospital, mes), quantidade in sorted(
        alertas_hospital_mes.items()
    ):

        print(
            f"Hospital {hospital} | "
            f"{mes}: {quantidade} alertas"
        )


if __name__ == "__main__":

    iniciar_simulacao()
