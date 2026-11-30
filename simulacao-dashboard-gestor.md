# Simulação — Dashboard do Gestor(a)

Este documento descreve o cenário simulado criado para demonstrar a dashboard, como ele é
gerado e qual narrativa ele conta. **Os dados são simulados**, mas mantêm exatamente o mesmo
esquema da Silver e respeitam as regras reais do banco.

---

## Objetivo

Substituir os números pouco apresentáveis do dado real (MTTR de ~22.000 min) por um cenário
controlado e realista, sem alterar o coletor, o `bronze_to_silver.py` nem a lógica do gold.

O dado real não estava "errado": o MTTR vinha de `resolutiondate - created` de chamados
antigos. O que aconteceu foi um cenário de demonstração, não uma correção de cálculo.

---

## Arquivos envolvidos

| Arquivo | Função |
|---|---|
| `etl/jira/bronze_to_silver_ginfra_simulacao.py` | Gera o CSV com `random.seed(42)` (reproduzível) |
| `bucket-silver/jira/chamados_jira_simulacao.csv` | Chave no S3, separada da Silver real |
| `bucket-gold/jira/dashboard-gestor/empresa_1.json` | JSON da dashboard, gerado a partir da simulação |

O gerador **não modifica** `chamados_jira.csv`. A alternância é feita pela variável
`SILVER_KEY` no `.env`, lida pelo gold.

---

## Esquema do CSV

Idêntico ao produzido pelo `bronze_to_silver.py`:

```
id_chamado;mac;componente;descricao;status;responsavel;
data_abertura;data_atualizacao;data_resolucao;tempo_resolucao_min
```

- Separador `;`
- Datas no formato `2026-11-28 10:34:00.000000+00:00`
- `tempo_resolucao_min` float, vazio quando o chamado está aberto
- MACs reais do banco (São Donato, Barão de Lucena e Regional Norte), para os chamados
  serem vinculados aos hospitais pelo gold
- Linhas ordenadas do mais recente para o mais antigo

---

## Cenário atual

**Rota estável, com leve aumento nas ocorrências.**

| Mês | Alertas | Resolvidos | MTTR |
|---|---|---|---|
| Set/2026 | 24 | 22 | 78 min |
| Out/2026 | 24 | 22 | 79 min |
| Nov/2026 | **26** | 24 | **78 min** |

Limites contratuais:

- **10 alertas por hospital/mês** → 3 hospitais com equipamento = **teto de 30**
- **MTTR de 90 min**

Por que 10 por hospital e não 40? Santa Marcelina tem contrato, mas **nenhum equipamento**,
então não gera chamado. A consulta do gold soma só os hospitais com máquina monitorada.

---

## O que a dashboard mostra

### Manter (KPIs)

| KPI | Valor | Leitura |
|---|---|---|
| Ocorrências | 26 (teto 30) | **+2** — leve alta, ponto de atenção |
| MTTR | 78 min (meta 90) | **−1** — melhorou |
| Limite de alertas | 30 | dentro |

### Acompanhar (gráficos)

- Mensal: ocorrências `24 → 24 → 26`, MTTR `78 → 79 → 78`
- Semanal: ocorrências `16, 19, 23, 16` e MTTR `81, 78, 79, 76`
- Hospitais: São Donato 9 (**+1**, MTTR 74), Barão de Lucena 8 (**−1**, MTTR 80),
  Regional Norte 9 (**+2**, MTTR 81)

### Investigar (regressão)

- São Donato: `9, 8, 9` → previsto 8,7
- Barão de Lucena: `8, 9, 8` → previsto 8,3
- Regional Norte: `7, 7, 9` → previsto **9,7**, perto do limite de 10

**Leitura da história:** São Donato e Barão de Lucena oscilaram um chamado para cada lado
e se anularam no total. Quem puxou o KPI para cima foi o Regional Norte. Mesmo com mais
chamados, o tempo de atendimento não piorou — a equipe absorveu a demanda.

---

##  Como regenerar

Para mudar o cenário, edite o dicionário `CONFIG` no gerador:

```python
CONFIG = {
    9:  {"quantidades": [(SAO_DONATO, 9), (BARAO_DE_LUCENA, 8), (REGIONAL_NORTE, 7)], "mttr": 80},
    10: {"quantidades": [(SAO_DONATO, 8), (BARAO_DE_LUCENA, 9), (REGIONAL_NORTE, 7)], "mttr": 81},
    11: {"quantidades": [(SAO_DONATO, 9), (BARAO_DE_LUCENA, 8), (REGIONAL_NORTE, 9)], "mttr": 77},
}
```

`quantidades` controla o número de alertas por hospital e `mttr` a média desejada de
minutos de resolução. O `random.seed(42)` garante sempre o mesmo resultado.

---

## ⚠️ Transparência e ressalvas

- Os dados são **simulados para demonstração**, mas usam o
  esquema real e as regras reais de SLA.
- O pipeline real continua disponível: basta remover `SILVER_KEY` do `.env`.