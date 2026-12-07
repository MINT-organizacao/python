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

# NOVA REGRA: 5 hospitais x 2 terminais = 10 terminais; 10 x 6 meses x 3 arquivos = 180 arquivos
MAX_ARQUIVOS = 180
ARQUIVOS_POR_MES = 3
CAPTURAS_POR_ARQUIVO = 5
NUM_HOSPITAIS = 5
TERMINAIS_POR_HOSPITAL = 2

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


def buscar_equipamento_por_id(id_equipamento):
    # Usada só pelo bloco adicional: o equipamento pode não ser simulado (MAC 02:00:00:00:%).
    conexao = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE")
    )

    cursor = conexao.cursor(dictionary=True)

    cursor.execute("""
        SELECT
            id,
            fk_empresa,
            fk_hospital,
            mac_address
        FROM equipamento
        WHERE id = %s
    """, (id_equipamento,))

    equipamento = cursor.fetchone()

    if equipamento is not None:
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

    return equipamento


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
    # NOVA REGRA: no mês corrente (parcial) as faixas cobrem só até "agora",
    # para que todos os arquivos do mês caibam e o total seja exatamente o previsto.
    # Nos meses completos o valor é o mesmo de antes (dias do mês * 86400).
    total_segundos = min(
        mes.days_in_month * 86400,
        int((agora - inicio).total_seconds())
    )
    segundos_por_faixa = total_segundos // quantidade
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

    # NOVA REGRA: 5 hospitais, 2 terminais por hospital (10 terminais ao todo)
    hospitais_selecionados = sorted(
        {equipamento["fk_hospital"] for equipamento in equipamentos}
    )[:NUM_HOSPITAIS]
    if len(hospitais_selecionados) < NUM_HOSPITAIS:
        raise ValueError(
            f"Esperados {NUM_HOSPITAIS} hospitais com terminais simulados; "
            f"encontrados {len(hospitais_selecionados)}."
        )
    equipamentos_selecionados = []
    for id_hospital_sel in hospitais_selecionados:
        do_hospital = [
            equipamento
            for equipamento in equipamentos
            if equipamento["fk_hospital"] == id_hospital_sel
        ][:TERMINAIS_POR_HOSPITAL]
        if len(do_hospital) < TERMINAIS_POR_HOSPITAL:
            raise ValueError(
                f"Hospital {id_hospital_sel} tem menos de {TERMINAIS_POR_HOSPITAL} terminais simulados."
            )
        equipamentos_selecionados += do_hospital
    equipamentos = equipamentos_selecionados
    hospitais = [h for h in hospitais if h in hospitais_selecionados]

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

    # === INÍCIO DO BLOCO ADICIONAL: arquivos extras do terminal 1 (empresa 1 / hospital 1) ===
    ID_EMPRESA_EXTRA = 1
    ID_HOSPITAL_EXTRA = 1
    ID_TERMINAL_EXTRA = 1
    QUANTIDADE_ARQUIVOS_EXTRAS = 12      # regra anterior: 12 arquivos, 1 minuto entre eles
    HORAS_RECENTES = 9                   # NOVA REGRA: últimas 9 horas
    MINUTOS_SCRIPTS_RECENTES = (0, 30)   # NOVA REGRA: 2 "scripts" por hora -> 9 x 2 = 18 arquivos

    equipamento_extra = next(
        (e for e in equipamentos if e["id"] == ID_TERMINAL_EXTRA),
        None
    )

    if equipamento_extra is None:
        # Ex.: terminal 1 é a máquina real, fora da lista de simulados
        equipamento_extra = buscar_equipamento_por_id(ID_TERMINAL_EXTRA)
        if equipamento_extra is not None:
            for componente in equipamento_extra["componentes"]:
                preparar_faixas(componente)

    if (
        equipamento_extra is None
        or equipamento_extra["fk_empresa"] != ID_EMPRESA_EXTRA
        or equipamento_extra["fk_hospital"] != ID_HOSPITAL_EXTRA
        or not equipamento_extra["componentes"]
    ):
        raise ValueError(
            "Equipamento (empresa 1, hospital 1, terminal 1) não encontrado "
            "ou sem componentes ativos."
        )

    # Dia mais recente da simulação: DATA_CORTE é o limite exclusivo (04/12/2026) -> 03/12/2026
    dia_extra = DATA_CORTE - timedelta(days=1)
    inicio_extra = dia_extra.replace(hour=12, minute=0, second=0, microsecond=0)

    # NOVA REGRA: as últimas 9 horas antes do corte (15:00 a 23:59 de 03/12/2026)
    inicio_recentes = DATA_CORTE - timedelta(hours=HORAS_RECENTES)

    mes_extra = pd.Period(dia_extra, freq="M")
    mac_extra = equipamento_extra["mac_address"]

    # Mesma derivação de fatores da simulação histórica (sorteio por MAC / hospital)
    fator_hospital_extra = random.Random(f"hospital-{ID_HOSPITAL_EXTRA}").uniform(0.5, 2.0)
    sorteio_extra = random.Random(mac_extra)
    fator_terminal_extra = sorteio_extra.uniform(0.5, 1.5)
    componente_critico_extra = sorteio_extra.choice(equipamento_extra["componentes"])["identificador"]
    fator_mes_extra = random.Random(f"{mes_extra}-{ID_HOSPITAL_EXTRA}").uniform(0.4, 1.8)

    arquivos_adicionais = []

    # Regra anterior: 12 arquivos, cada um começando 1 minuto depois do anterior
    for indice_extra in range(QUANTIDADE_ARQUIVOS_EXTRAS):
        arquivos_adicionais.append(
            ("1 minuto", inicio_extra + timedelta(minutes=indice_extra))
        )

    # NOVA REGRA: 1 arquivo por hora em cada um dos 2 scripts, nas últimas 9 horas (18 arquivos)
    for hora_extra in range(HORAS_RECENTES):
        for minuto_script in MINUTOS_SCRIPTS_RECENTES:
            arquivos_adicionais.append(
                (
                    "ultimas horas",
                    inicio_recentes + timedelta(hours=hora_extra, minutes=minuto_script)
                )
            )

    print("\n================================")
    print("ARQUIVOS ADICIONAIS (EMPRESA 1 / HOSPITAL 1 / TERMINAL 1)")
    print("================================")

    arquivos_extras = 0
    capturas_extras = 0
    alertas_extras = 0
    arquivos_extras_por_grupo = {}

    for grupo, data_captura in arquivos_adicionais:

        random.seed(f"leituras-{mac_extra}-{data_captura}")

        dados = coletar_dados(
            equipamento_extra,
            data_captura,
            fator_hospital_extra,
            fator_terminal_extra,
            fator_mes_extra,
            componente_critico_extra,
            False
        )

        salvar_dados(
            dados,
            equipamento_extra,
            dados["horario"].iloc[-1]  # mesma regra de nomeação dos arquivos originais
        )

        quantidade_alertas = contar_alertas(
            dados,
            equipamento_extra["componentes"]
        )

        arquivos_extras += 1
        capturas_extras += len(dados)
        alertas_extras += quantidade_alertas
        arquivos_extras_por_grupo[grupo] = arquivos_extras_por_grupo.get(grupo, 0) + 1

        print(
            f"Arquivo extra {arquivos_extras} ({grupo}) | "
            f"Hospital {ID_HOSPITAL_EXTRA} | "
            f"{mac_extra} | "
            f"Início: {data_captura.strftime('%d/%m/%Y %H:%M:%S')} | "
            f"Alertas: {quantidade_alertas}"
        )

    print("\nTotal de arquivos adicionais:", arquivos_extras)
    for grupo, quantidade in arquivos_extras_por_grupo.items():
        print(f"  {grupo}: {quantidade}")
    print("Total de capturas adicionais:", capturas_extras)
    print("Total de alertas adicionais:", alertas_extras)
    # === FIM DO BLOCO ADICIONAL ===


if __name__ == "__main__":

    iniciar_simulacao()