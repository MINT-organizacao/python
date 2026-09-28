import mysql.connector
import csv
import os

db_connection = mysql.connector.connect(
    host = "localhost",
    user = "aluno",
    password = "sptech",
    database = "mintBD"
)

# =====================================================================
# COMUNICAÇÃO COM O BANCO DE DADOS
# =====================================================================
def buscar_limites_no_banco(mac_address):
    """
    Função responsável por ir ao banco UMA ÚNICA VEZ e trazer as regras 
    específicas da máquina lida no CSV.
    """
    print(f"Consultando banco de dados para o MAC: {mac_address}...")
    
    cursor = db_connection.cursor()


    cursor.execute(f"""
        SELECT cm.nome_comp, cm.tipo_valor, ec.limite_maximo FROM equipamento e
            INNER JOIN equip_comp ec ON ec.fk_equipamento = e.id
            INNER JOIN componente_monitorado cm ON ec.fk_componente = cm.id
                WHERE e.mac_address = '{mac_address}'
    """)

    parametros_sql = cursor.fetchall()

    print(parametros_sql)

    limites ={}

    for linha in parametros_sql:
        nome_comp = linha[0]
        tipo_valor = linha[1]
        limite_max = linha[2]

        limites[nome_comp] = {
            "limite": limite_max,
            "tipo":tipo_valor
        }


    return limites



# =====================================================================
# REGRAS DE DISCRETIZAÇÃO
# =====================================================================
def avaliar_metrica(nome_componente, valor_atual, regra_banco):
    """
    Função responsável por pegar as metricas e discretizar de acordo com os parametros
    que veio do banco.
    """
    limite = float(regra_banco["limite"])
    tipo = regra_banco["tipo"]
    
    if tipo == "Porcentagem":
        valor = float(valor_atual)
        if valor >= limite:
            return "CRÍTICO 🔴", f"Sobrecarga de {nome_componente}."
        elif valor >= (limite - 15.0):
            return "Atenção 🟡", f"Monitorar {nome_componente}."
        else:
            return "Normal 🟢", "Operação regular."
            
    elif tipo == "Gigabytes":
        valor = float(valor_atual)
        if valor <= limite:
            return "CRÍTICO 🔴", f"Espaço livre abaixo de {limite}GB!"
        else:
            return "Normal 🟢", "Espaço adequado."
            
    elif tipo == "Booleano":
        if str(valor_atual).strip() == "0":
            return "CRÍTICO 🔴", f"Serviço {nome_componente} está OFFLINE!"
        else:
             return "Normal 🟢", "Serviço rodando."
             
    else:
        return "Desconhecido ⚪", f"Tipo de valor '{tipo}' não mapeado."



# =====================================================================
# PROCESSAMENTO DO ARQUIVO CSV
# =====================================================================
def analisar_terminais_raiox(nome_arquivo):
    if not os.path.exists(nome_arquivo):
        print(f"Erro: Arquivo '{nome_arquivo}' não encontrado.")
        return

    print("=" * 60)
    print(" MINT: CENTRAL DE MONITORAMENTO DE TERMINAIS DE RAIO-X")
    print("=" * 60 + "\n")

    with open(nome_arquivo, 'r') as arquivo:
        leitor = csv.reader(arquivo, delimiter=';')
        
        linhas_csv = list(leitor)

        cabecalho = linhas_csv[0]
        
        if not cabecalho:
            print("Erro: O arquivo CSV e primeira linha com dados restá vazio.")
            return


        try:
            idx_mac = cabecalho.index("MAC")
            idx_usuario = cabecalho.index("USUARIO")
            idx_momento = cabecalho.index("MOMENTO DE CAPTURA")
        except ValueError as erro:
            print(f"Erro: Faltam colunas de identificação básicas no CSV. {erro}")
            return
            
        mac_do_arquivo = linhas_csv[1][idx_mac]
        
        # Chamando a função que devolve o dicionario do banco de dados de acordo com o mac
        limites = buscar_limites_no_banco(mac_do_arquivo)
        
        
        indices_dos_componentes = {}
        
        for nome_comp in limites.keys():
            if nome_comp in cabecalho:
                indices_dos_componentes[nome_comp] = cabecalho.index(nome_comp)
            else:
                print(f"⚠️ Aviso: Banco exige monitorar '{nome_comp}', mas a coluna não existe no CSV.")

        print("-" * 60)

        # Apresentação dos valores 
        for linha in linhas_csv[1:]:
            usuario = linha[idx_usuario]
            momento = linha[idx_momento]
            
            print(f"[{momento}] Op: {usuario}")
            
            # Loop que varre APENAS os componentes mapeados dinamicamente
            # O .items() serve para ler um dicionário pegando a "chave" e o "valor" ao mesmo tempo.
            for nome_comp, idx_coluna in indices_dos_componentes.items():
                valor_lido = linha[idx_coluna]
                limite_banco = limites[nome_comp]
                
                estado, acao = avaliar_metrica(nome_comp, valor_lido, limite_banco)
                print(f" ├─ {nome_comp} : {valor_lido}% -> {estado} | Ação: {acao}")
                
            print("-" * 60)



analisar_terminais_raiox('Eduarda.csv')