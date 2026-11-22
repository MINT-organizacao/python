import pandas as pd

def tratar_dados(caminho_csv):
    df = pd.read_csv(caminho_csv, sep=";") #le o csv e tranforma em data.framee

    df = df.melt(
        id_vars=["mac", "horario"], #colunas que vao ser fixas
        var_name="componente", #nome da coluna que guarda o comp
        value_name="valor" #nome da coluna que guarda valor
    )

    df["horario"] = pd.to_datetime(df["horario"], errors="coerce") #deixa horario padrao
    df["valor"] = pd.to_numeric(df["valor"], errors="coerce") #garante q tudo é numero

    df = df.dropna() #remove coleta invalida
    df = df.drop_duplicates() #remove duplicado

    return df