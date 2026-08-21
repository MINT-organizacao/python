import psutil
import time
import math
import datetime
from getmac import get_mac_address
import csv
import os


# a = append
def exportCsv(datas):

    # conteudo é verificado em byte
    file_exist = os.path.exists('dados-captura.csv') and os.path.getsize('dados-captura.csv') > 0

    with open('dados-captura.csv', 'a') as csvfile:

        if not file_exist:
            csv.writer(csvfile, delimiter = ';').writerow(['USUARIO','MOMENTO DE CAPTURA', 'CPU', 'RAM', 'DISCO', 'MAC'])
            

        csv.writer(csvfile, delimiter=';').writerow(datas)

        

def start_capture():

    user = "Ancelmo"

    # CPU USAGE
    cpu_percent = psutil.cpu_percent(interval=2)

    # RAM USAGE
    mem_ram_usage = psutil.virtual_memory().percent
    mem_ram_total = psutil.virtual_memory().total - psutil.swap_memory().total
    memory_tract = mem_ram_total / (1024**3)

    # DISK USAGE
    mem_disk_usage = psutil.disk_usage('/').percent
    mem_disk_total = psutil.disk_usage('/').total
    mem_disk_total_tract = mem_disk_total / (1024**3)

    now = datetime.datetime.now()
    date_hour = now.strftime("%d/%m/%Y %H:%M")

    # MAC
    mac = get_mac_address()

    datas = [user, date_hour, cpu_percent, mem_ram_usage, mem_disk_usage, mac]

    exportCsv(datas)
        

    print(f"""
    -------MINT: MONITORY AND INFRAESTRUCTURE TO X-RAY--------
    USUÁRIO: {user}
    MOMENTO DE CAPTURA: {date_hour}
    CPU: {cpu_percent}%
    RAM: {mem_ram_usage}% | {math.ceil(memory_tract)}gb
    DISCO: {mem_disk_usage}% | {math.ceil(mem_disk_total_tract)}gb
    MAC(ADDRESS): {mac}
    """)

for i in range(10):
    start_capture()
    time.sleep(10)