# Planejamento — Dashboard do Gestor (Silver → Gold)

Este documento descreve o que o arquivo `etl/jira/silver_to_gold_ginfra.py` faz, quais são
as regras aplicadas e quais alterações foram feitas para ele alimentar a dashboard do gestor.

---

## Objetivo

Ler os chamados já tratados na camada **Silver** (Jira), cruzar com dados do **MySQL** e
gravar **um JSON por empresa** na camada **Gold** do S3. Esse JSON é consumido pela dashboard.
Os **textos, cores e títulos** da tela ficam no front; aqui só são calculados os números.

---

## Fluxo completo

```
Jira (API)
   ↓  collectors/jira_collector.py
Bronze  → bucket-bronze/jira/SUP-XXX.json 
   ↓  etl/jira/bronze_to_silver.py
Silver  → bucket-silver/jira/chamados_jira.csv  (CSV único, separador ";")
   ↓  etl/jira/silver_to_gold_ginfra.py
Gold    → bucket-gold/jira/dashboard-gestor/empresa_{id}.json
   ↓
Dashboard (front)
```

---

## Caminhos configurados

| Constante | Observação |
|---|---|
| `NOME_BUCKET` | vem do `.env` |
| `SILVER` | permite alternar real/simulação |
| `GOLD` | um JSON por empresa |

O `.env` é carregado a partir da raiz do repositório (`parents[2]`) e o cliente S3 é criado
uma única vez, na importação do módulo.

---

##  Entradas

### 1. Silver (S3)

`ler_silver()` faz `get_object`, decodifica UTF-8 e lê com `csv.DictReader(delimiter=";")`.
Colunas esperadas (mesmo esquema do `bronze_to_silver.py`):

```
id_chamado;mac;componente;descricao;status;responsavel;
data_abertura;data_atualizacao;data_resolucao;tempo_resolucao_min
```

Deste CSV o gold usa efetivamente três colunas: `mac`, `data_abertura` e
`tempo_resolucao_min`. As demais existem para manter compatibilidade com a Silver real.

### 2. MySQL (`buscar_dados_banco`)

| Consulta | O que retorna |
|---|---|
| `equipamento ⋈ hospital` | MAC → id/nome do hospital (para vincular o chamado) |
| `hospital ⋈ equipamento` | Hospitais da empresa que têm terminal cadastrado |
| `sla_regra.tipo = 'MTTR'` | Meta de minutos (padrão: 90) |
| `sla_regra.tipo = 'LIMITE_ALERTAS'` | **Soma** dos limites dos hospitais com equipamento (padrão: 10) |

`listar_empresas()` descobre quais empresas têm equipamento (`SELECT DISTINCT fk_empresa`)
e o gold gera um JSON para cada uma.

> **Alteração aplicada:** A consulta filtra com `EXISTS` os hospitais que
> possuem equipamento e soma os limites. Como Santa Marcelina não tem máquina monitorada,
> o teto enviado ao front é **3 × 10 = 30**, e não 40.

---

## Regras e auxiliares

| Função | Regra |
|---|---|
| `arredondar` | imita `Math.round` do JS (`floor(x + 0.5)`) |
| `arredondar_um` | uma casa decimal, como no JS |
| `media(soma, qtd)` | evita divisão por zero |
| `obter_mes` | primeiros 7 caracteres de `data_abertura` (`2026-11`) |
| `obter_semana` | dia do mês (posições 8–9) → semanas 1 a 4 |
| `minutos_resolucao` | `None` quando o chamado não foi resolvido |
| `rotulo_mes` | `2026-11` → `Nov/2026` |
| `ultimos_meses` | 3 meses terminando no mês atual, em ordem crescente |
| `acumular` | conta total, soma minutos e quantidade de resolvidos |

---

## Agregação (estado único compartilhado)

`agregar()` faz uma única passada e reaproveita o estado em todos os cards:

1. `construir_indice_mac()` — MACs em maiúsculas, sem espaços.
2. `preparar_dicionarios()` — pré-carrega os hospitais em todos os níveis de contagem.
3. `acumular_geral()` — totais por mês, semana e hospital; define `mes_atual`.
4. `acumular_hospitais()` — segunda passada comparando mês atual × anterior.
5. `calcular_destaques()` — hospital com mais ocorrências e com maior MTTR do mês.

O estado devolvido contém também `variacao_ocorrencias`, `variacao_mttr`,
`maior_ocorrencia` e `maior_mttr`.

---

## Cards e JSON final

| Chave no JSON | Conteúdo |
|---|---|
| `hospitais` | Lista com `id`, `nome`, `ocorrencias`, `mttrMin` e `variacao` |
| `resumo` | KPIs: metas, total/variação de ocorrências, MTTR/variação, destaques |
| `periodos` | `Mensal` (3 meses) e `Semanal` (4 semanas) com labels, ocorrências, MTTR e `metaSla` |
| `regressao` | Por hospital: 3 meses reais + linha de tendência + 1 mês previsto (`np.polyfit`) |
| `labelsRegressao` | Ex.: `Set/2026`, `Out/2026`, `Nov/2026`, `Dez/2026 (Prev.)` |
| `comparacao` | Texto do badge: `Out/2026 e Nov/2026` |

`enviar_gold()` grava com `json.dumps(ensure_ascii=False)` e `ContentType=application/json`.
Se uma empresa falhar, `transformar()` captura a exceção e segue para a próxima.


---