import psutil
import time
import math
import datetime
from getmac import get_mac_address
import csv
import os

def exportCsv(datas):

    # conteudo é verificado em byte
    file_exist = os.path.exists('dados-captura.csv') and os.path.getsize('dados-captura.csv') > 0

    with open('dados-captura.csv', 'a') as csvfile:

        if not file_exist:
        
            csv.writer(csvfile, delimiter = ';').writerow(['USUARIO','MOMENTO DE CAPTURA', 'CPU', 'RAM', 'DISCO', 'MAC', 'UPTIME'])
            
        csv.writer(csvfile, delimiter=';').writerow(datas)
        
def start_capture():

    user = "Ancelmo"

    # CPU USAGE
    cpu_percent = psutil.cpu_percent(interval=2)

    # RAM USAGE 
    mem_ram_usage = psutil.virtual_memory().percent
    mem_ram_total = psutil.virtual_memory().total
    memory_tract = mem_ram_total / (1024**3)

    # DISK USAGE
    mem_disk_usage = psutil.disk_usage('/').percent
    mem_disk_total = psutil.disk_usage('/').total
    mem_disk_total_tract = mem_disk_total / (1024**3)

    now = datetime.datetime.now()
    date_hour = now.strftime("%d/%m/%Y %H:%M")

    # MAC
    mac = get_mac_address()
    
    # UPTIME (Cálculo do tempo de atividade)
    boot_time = psutil.boot_time() 
    uptime_seconds = time.time() - boot_time 
    uptime_formatado = str(datetime.timedelta(seconds=int(uptime_seconds))) 

    # Adicionando o uptime na lista de dados que vai para o CSV
    datas = [user, date_hour, cpu_percent, mem_ram_usage, mem_disk_usage, mac, uptime_formatado]

    exportCsv(datas)
        
    print(f"""
    -------MINT: MONITORY AND INFRAESTRUCTURE TO CONSOLE--------
    USUÁRIO: {user}
    MOMENTO DE CAPTURA: {date_hour}
    USO DE CPU EM (%): {cpu_percent}%
    RAM: {mem_ram_usage}% | {math.ceil(memory_tract)}gb
    DISCO: {mem_disk_usage}% | {math.ceil(mem_disk_total_tract)}gb
    MAC(ADDRESS): {mac}
    TEMPO LIGADO EM USO (UPTIME): {uptime_formatado}
    """)

for i in range(10):
    start_capture()
    time.sleep(5)