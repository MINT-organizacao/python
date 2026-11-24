from etl.monitoring_.bronze import NOME_DO_BUCKET


# gold
def gold(s3_client, df, nome_arquivo_saida, pasta_data):

    conteudo_json = df.to_json(
        orient='records',
        force_ascii=False,
        indent=4
    )

    nome_arquivo_gold = nome_arquivo_saida.replace(':', '-').replace('.csv', '.json')

    caminho_s3_gold = f"bucket-gold/{nome_arquivo_gold}"

    print(f"envia /{NOME_DO_BUCKET}/{caminho_s3_gold}")

    s3_client.put_object(
        Bucket=NOME_DO_BUCKET,
        Key=caminho_s3_gold,
        Body=conteudo_json,
        ContentType='application/json'
    )

    print("upload gold ok")
