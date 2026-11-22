import io

from etl.monitoring_.bronze import NOME_DO_BUCKET

# colunas de cada componente (iguais ao header do escrita.py)
COLUNAS_CPU = ['cpu_usada_pct', 'quantidade_nucleos', 'frequencia_cpu_ghz', 'processos_cpu']
COLUNAS_MEMORIA = ['memoria_total_gb', 'memoria_usada_pct', 'memoria_disponivel_gb']
COLUNAS_DISCO = ['disco_total_gb', 'disco_usado_gb', 'disco_disponivel_gb', 'disco_usado_pct']
COLUNAS_REDE = ['bytes_enviados', 'bytes_recebidos', 'erros_entrada', 'erros_saida', 'pacotes_descartados']
COLUNAS_UPTIME = ['uptime']


def extrair_id_empresa(nome_arquivo):
    try:
        numeros = nome_arquivo.split('-')[0]
        return int(numeros)
    except Exception:
        return None


def validar_componente(df, nome, colunas):
    total_linhas = len(df)
    total_celulas = total_linhas * len(colunas)
    qtd_nulos = df[colunas].isnull().sum().sum()

    if qtd_nulos == total_celulas:
        print(f"{nome} não é monitorado")
        return True

    if qtd_nulos == 0:
        return True

    print(f"{nome} tem vazio erro")
    return False


def validar_colunas(df):
    if df['horario'].isnull().sum() > 0:
        print("ERRO: a coluna horario tem valores vazios")
        return False

    if df['mac'].isnull().sum() > 0:
        print("ERRO: a coluna mac tem valores vazios")
        return False

    if validar_componente(df, "cpu", COLUNAS_CPU) == False:
        return False

    if validar_componente(df, "memoria", COLUNAS_MEMORIA) == False:
        return False

    if validar_componente(df, "disco", COLUNAS_DISCO) == False:
        return False

    if validar_componente(df, "rede", COLUNAS_REDE) == False:
        return False

    if validar_componente(df, "uptime", COLUNAS_UPTIME) == False:
        return False

    return True


# Silver
def silver(s3_client, df, nome_arquivo, data_atual):

    # limpa linha vazia
    df = df.dropna(how='all')

    if df.empty:
        print(f"{nome_arquivo} ficou vazio")
        return None, None, None

    if validar_colunas(df) == False:
        print(f"{nome_arquivo} erro colunas")
        return None, None, None

    id_empresa = extrair_id_empresa(nome_arquivo)

    if id_empresa is None:
        print(f"Erro id empresa{nome_arquivo}.")
        return None, None, None

    df['id_empresa'] = id_empresa

    df['horario'] = df['horario'].astype(str)
    df['data'] = df['horario'].str.split(' ').str[0]
    df['hora'] = df['horario'].str.split(' ').str[1]

    df = df.drop(columns=['horario'])

    df['mac'] = df['mac'].astype(str).str.upper().str.replace(':', '')

    if df['uptime'].isnull().sum() == 0:
        df['uptime'] = df['uptime'].astype(str).str.strip()

    ano = data_atual.strftime('%Y')
    mes = data_atual.strftime('%m')
    dia = data_atual.strftime('%d')
    hora_atual = data_atual.strftime('%H-%M-%S-%f')

    mac_atual = df['mac'].iloc[0]

    nome_arquivo_saida = f"{id_empresa}-{mac_atual}-{hora_atual}.csv"
    pasta_data = f"{ano}/{mes}/{dia}"

    caminho_s3_silver = f"bucket-silver/{pasta_data}/{nome_arquivo_saida}"

    buffer_csv = io.StringIO()

    df.to_csv(
        buffer_csv,
        sep=';',
        index=False,
        header=True
    )

    print(f"arquivo /{NOME_DO_BUCKET}/{caminho_s3_silver}")

    s3_client.put_object(
        Bucket=NOME_DO_BUCKET,
        Key=caminho_s3_silver,
        Body=buffer_csv.getvalue()
    )

    print("upload silver ok")

    return df, nome_arquivo_saida, pasta_data