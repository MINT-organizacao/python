import mysql.connector

db_connection = mysql.connector.connect(
    host = "seusDadosAqui",
    port = "seusDadosAqui",
    user = "seusDadosAqui",
    password = "seusDadosAqui",
    database = "seusDadosAqui"
)

cursor = db_connection.cursor()

tabelas = [
    "componente_monitorado",
    "empresa",
    "endereco",
    "equip_comp",
    "equipamento",
    "hospital",
    "usuario"
]

for tabela in tabelas:
    print(f"\nTABELA: {tabela.upper()}\n")

    cursor.execute(f"SELECT * FROM `{tabela}`")

    colunas = []

    for descricao in cursor.description:
        colunas.append(descricao[0])

    print("Colunas:", colunas)

    resultados = cursor.fetchall()

    if resultados:
        for linha in resultados:
            print(linha)
    else:
        print("Nenhum registro encontrado.")

cursor.close()
db_connection.close()