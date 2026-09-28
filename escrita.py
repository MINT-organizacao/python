import pandas as pd # pip install pandas
import psutil # pip install psutil
import time
from datetime import datetime, timedelta # pip install datetime
from getmac import get_mac_address # pip install get-mac
import os


while True:
    try:
        console = str(input("\nQual o console de Raio-X? "))
        break
    except ValueError:
        print("Escreva o código do console corretamente")


header = [
    'mac',
    'console',
    'horario',
    'cpu_usada_pct', 
    'quantidade_nucleos', 
    'frequencia_cpu_ghz', 
    'load_average', 
    'processos_cpu', 
    'memoria_total_gb', 
    'memoria_usada_pct', 
    'memoria_disponivel_gb', 
    'disco_total_gb', 
    'disco_usado_gb', 
    'disco_disponivel_gb', 
    'disco_usado_pct', 
    'bytes_enviados', 
    'bytes_recebidos', 
    'erros_entrada', 
    'erros_saida', 
    'pacotes_descartados',
    'uptime'
]


lista_dados = []

# UPTIME (Cálculo do tempo de atividade)
boot_time = psutil.boot_time() 

for x in range(5):

    uptime_seconds = time.time() - boot_time 
    uptime_formatado = str(timedelta(seconds=int(uptime_seconds))) 

    dados = {
        'mac': get_mac_address(),
        'console': console,
        'horario': datetime.now().strftime("%Y-%m-%d %H:%M:%S"),

        'cpu_usada_pct': psutil.cpu_percent(interval=1),
        'quantidade_nucleos': psutil.cpu_count(),
        'frequencia_cpu_ghz': round(psutil.cpu_freq().current / 1000, 1),
        'load_average': round(psutil.getloadavg()[0], 1),
        'processos_cpu': len(psutil.pids()),

        'memoria_total_gb': round(psutil.virtual_memory().total / (1024**3), 0),
        'memoria_usada_pct': psutil.virtual_memory().percent,
        'memoria_disponivel_gb': round(psutil.virtual_memory().free / (1024**3), 1),


        'disco_total_gb': round(psutil.disk_usage("/").total / (1024**3), 0),
        'disco_usado_gb': round(psutil.disk_usage("/").used / (1024**3), 1),
        'disco_disponivel_gb': round(psutil.disk_usage("/").free / (1024**3), 1),
        'disco_usado_pct': psutil.disk_usage("/").percent,

        'bytes_enviados': psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).bytes_sent,
        'bytes_recebidos': psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).bytes_recv,
        'erros_entrada': psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).errin,
        'erros_saida': psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).errout,
        'pacotes_descartados': psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).dropin + psutil.net_io_counters(
            pernic=False,
            nowrap=True
        ).dropout,

        'uptime': uptime_formatado
    }

    time.sleep(2)
    lista_dados.append(dados)


dados = pd.DataFrame(lista_dados, columns=header)

if os.path.exists(f'./csv/{console}.csv'):

    dados.to_csv(
        f'./csv/{console}.csv',
        mode='a',
        sep=';',
        index=False,
        header=False
    )

else:

    dados.to_csv(
        f'./csv/{console}.csv',
        mode='w',
        sep=';',
        index=False,
        header=True
    )
    