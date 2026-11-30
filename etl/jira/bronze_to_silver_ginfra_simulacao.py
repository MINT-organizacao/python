# =============================================================================
# SIMULAÇÃO DO SILVER - CENÁRIO REALISTA DA HELENA
# -----------------------------------------------------------------------------
# Gera um CSV separado, com a MESMA estrutura do chamados_jira.csv do Silver.
# Cada hospital tem limite de 10 alertas/mes no banco. Só 3 tem equipamento,
# então o teto real da empresa e 30 alertas/mes.
# Não altera o coletor, nem o bronze_to_silver, nem o silver_to_gold_ginfra.
# =============================================================================

import csv                   # escreve o CSV com o mesmo separador da Silver
import os
import random                # geracao deterministica (seed fixa)
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
from dotenv import load_dotenv

BASE = Path(__file__).resolve().parents[2]
load_dotenv(BASE / ".env")

NOME_BUCKET = os.getenv("NOME_BUCKET")
SILVER_SIMULACAO = "bucket-silver/jira/chamados_jira_simulacao.csv"
ARQUIVO_LOCAL = BASE / "data" / "chamados_jira_simulacao.csv"

s3 = boto3.client("s3")

# MACs reais do banco (equipamento da empresa 1), para os chamados serem vinculados
SAO_DONATO = "E0:D5:5D:1C:F8:E5"
BARAO_DE_LUCENA = "5C:62:8B:D9:69:02"
REGIONAL_NORTE = "EC:91:61:8C:2F:07"

COMPONENTES = ["RAM", "CPU", "Disco", "Rede"]

COLUNAS = [
    "id_chamado", "mac", "componente", "descricao", "status", "responsavel",
    "data_abertura", "data_atualizacao", "data_resolucao", "tempo_resolucao_min"
]

# quantidades por hospital / mttr medio / chamados ainda abertos
# Rota estável: São Donato e Barão oscilam 1 para cada lado (se anulam).
# Regional Norte sobe 7 -> 7 -> 9 e puxa o total: Set 24, Out 24, Nov 26 (teto = 30).
# O MTTR melhora no ultimo mẽs: a equipe absorveu a demanda.
CONFIG = {
    9:  {"quantidades": [(SAO_DONATO, 9), (BARAO_DE_LUCENA, 8), (REGIONAL_NORTE, 7)], "mttr": 80, "abertos": 2},
    10: {"quantidades": [(SAO_DONATO, 8), (BARAO_DE_LUCENA, 9), (REGIONAL_NORTE, 7)], "mttr": 81, "abertos": 2},
    11: {"quantidades": [(SAO_DONATO, 9), (BARAO_DE_LUCENA, 8), (REGIONAL_NORTE, 9)], "mttr": 77, "abertos": 2},
}


def formatar_data(data):
    # Mesmo formato que o pandas escreve na Silver: 2026-11-03 08:25:00.000000+00:00
    return data.strftime("%Y-%m-%d %H:%M:%S.%f") + "+00:00"


def montar_linha(id_chamado, mes, dia, hora, minuto, mac, componente, percentual, minutos):
    abertura = datetime(2026, mes, dia, hora, minuto, tzinfo=timezone.utc)
    descricao = (
        f"[Console - {mac}] Apresentou uso de {componente} "
        f"usada em {percentual:.2f} % fora do limite"
    )

    if minutos is None:
        return {
            "id_chamado": id_chamado,
            "mac": mac,
            "componente": componente,
            "descricao": descricao,
            "status": "Aberto",
            "responsavel": "",
            "data_abertura": formatar_data(abertura),
            "data_atualizacao": formatar_data(abertura + timedelta(seconds=1)),
            "data_resolucao": "",
            "tempo_resolucao_min": "",
        }

    resolucao = abertura + timedelta(minutes=minutos)
    return {
        "id_chamado": id_chamado,
        "mac": mac,
        "componente": componente,
        "descricao": descricao,
        "status": "Concluído",
        "responsavel": "Luiza Macedo",
        "data_abertura": formatar_data(abertura),
        "data_atualizacao": formatar_data(resolucao + timedelta(milliseconds=50)),
        "data_resolucao": formatar_data(resolucao),
        "tempo_resolucao_min": str(float(minutos)),
    }


def gerar_mes(mes, config, proximo_id):
    """Devolve (linhas, proximo_id) para um mẽs."""
    registros = []

    for indice_hospital, (mac, quantidade) in enumerate(config["quantidades"]):
        for indice in range(quantidade):
            # Dias espalhados entre 1 e 28 (o gold so le semanas 1 a 4).
            # Passo 9 + deslocamento por hospital/mẽs evita concentrar tudo na semana 1.
            dia = 1 + ((indice * 9 + indice_hospital * 5 + mes) % 28)

            registros.append({
                "id": proximo_id,
                "mes": mes,
                "dia": dia,
                "hora": random.randint(7, 18),
                "minuto": random.randint(0, 59),
                "mac": mac,
                "componente": COMPONENTES[(indice + indice_hospital + mes) % len(COMPONENTES)],
                "percentual": round(random.uniform(85.0, 98.5), 2),
                "minutos": max(40, min(115, round(random.gauss(config["mttr"], 13)))),
            })
            proximo_id += 1

    # Um chamado aberto no primeiro e no último hospital do mês
    for indice_aberto in (0, -1):
        hospital = config["quantidades"][indice_aberto][0]
        alvo = [r for r in registros if r["mac"] == hospital][-1]
        alvo["minutos"] = None

    # Ordena do mais recente para o mais antigo, como uma busca do Jira
    registros.sort(key=lambda r: (r["dia"], r["id"]), reverse=True)
    linhas = [
        montar_linha(
            f"SIM-{r['id']:03d}", r["mes"], r["dia"], r["hora"], r["minuto"],
            r["mac"], r["componente"], r["percentual"], r["minutos"]
        )
        for r in registros
    ]
    return linhas, proximo_id


def gerar():
    random.seed(42)  # sempre a mesma simulação

    # Gera em ordem crescente so para numerar os IDs; a saida fica invertida
    por_mes = {}
    proximo_id = 1
    for mes in (9, 10, 11):
        linhas, proximo_id = gerar_mes(mes, CONFIG[mes], proximo_id)
        por_mes[mes] = linhas

    linhas = por_mes[11] + por_mes[10] + por_mes[9]

    ARQUIVO_LOCAL.parent.mkdir(parents=True, exist_ok=True)
    with open(ARQUIVO_LOCAL, "w", encoding="utf-8", newline="") as arquivo:
        escritor = csv.DictWriter(arquivo, fieldnames=COLUNAS, delimiter=";")
        escritor.writeheader()
        escritor.writerows(linhas)

    # Envia para uma chave separada; o Silver original fica intacta
    s3.put_object(
        Bucket=NOME_BUCKET,
        Key=SILVER_SIMULACAO,
        Body=ARQUIVO_LOCAL.read_bytes(),
        ContentType="text/csv"
    )

    print("Simulacao gerada:", ARQUIVO_LOCAL)
    print("Enviada para S3:", SILVER_SIMULACAO)
    print("Total de chamados:", len(linhas))
    for mes in (9, 10, 11):
        do_mes = por_mes[mes]
        resolvidos = [
            float(l["tempo_resolucao_min"]) for l in do_mes if l["tempo_resolucao_min"]
        ]
        print(
            f"  Mes {mes:02d}: {len(do_mes)} alertas, "
            f"{len(resolvidos)} resolvidos, MTTR {round(sum(resolvidos) / len(resolvidos))} min"
        )
    print("  Teto contratual (hospitais com equipamento): 30 alertas/mes")


if __name__ == "__main__":
    gerar()
