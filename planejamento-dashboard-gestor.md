# Planejamento — Dashboard do Gestor (Silver → Gold)

Este documento descreve o que o arquivo `etl/jira/silver_to_gold_ginfra.py` faz, quais são
as regras aplicadas e como ele roda como **AWS Lambda** para alimentar a dashboard do
gestor. Os **textos, cores e títulos** da tela ficam no front; aqui só são calculados
os números.

---

## Objetivo

Ler os chamados já tratados na camada **Silver** (Jira), cruzar com dados do **MySQL** e
gravar **um JSON por empresa** na camada **Gold** do S3. O processamento é feito com
`pandas` e `numpy`, e o ponto de entrada é `lambda_handler`.

---

## Fluxo completo

```
Jira (API)
   ↓  collectors/jira_collector.py
Bronze  → bucket-bronze/jira/SUP-XXX.json
   ↓  etl/jira/bronze_to_silver.py
Silver  → bucket-silver/jira/chamados_jira.csv  (CSV único, separador ";")
   ↓  etl/jira/silver_to_gold_ginfra.py  (AWS Lambda, sob demanda)
Gold    → bucket-gold/jira/dashboard-gestor/empresa_{id}.json
   ↓
Dashboard (front)
```

---

## Configuração e ambiente

O módulo lê suas configurações de variáveis de ambiente:

| Constante / variável | Origem | Observação |
|---|---|---|
| `NOME_BUCKET` | `os.environ["NOME_BUCKET"]` | **obrigatória**; se faltar, falha na importação |
| `MODO_DEMO` | `os.environ.get("MODO_DEMO", "true")` | `"true"` (padrão) inclui os dados simulados |
| `DB_HOST`, `DB_USER`, `DB_PASSWORD` | `os.getenv(...)` | conexão MySQL |
| `DB_PORT` | `os.getenv(..., "3306")` | padrão 3306 |
| `DB_DATABASE` | `os.getenv(..., "db_mint")` | padrão `db_mint` |
| `SILVER` | fixo no código | `bucket-silver/jira/chamados_jira.csv` |
| `SILVER_DEMO` | fixo no código | `bucket-silver/jira/dados_simulados.csv` |
| `GOLD` | fixo no código | `bucket-gold/jira/dashboard-gestor/empresa_{id_empresa}.json` |
| `NOMES_MES` | fixo no código | `Jan`…`Dez`, usado nos rótulos |
| `COLUNAS` | fixo no código | esquema mínimo quando não há chamados |

O cliente S3 (`boto3.client("s3")`) é criado **uma única vez, na importação**. A conexão
MySQL usa `use_pure=True` e `connection_timeout=10`, adequados ao ambiente da Lambda.

---

## Entradas

### 1. Silver (S3) e simulação

`ler_silver()` e `ler_simulados()` fazem `get_object`, decodificam UTF-8 e leem o CSV
com `pandas.read_csv(StringIO(csv), sep=";", dtype={"mac": "string"})`. Se a chave não
existe (`NoSuchKey`), a função avisa no log e devolve um `DataFrame` vazio — o fluxo
continua.

Colunas esperadas no CSV real (mesmo esquema do `bronze_to_silver.py`):

```
id_chamado;mac;componente;descricao;status;responsavel;
data_abertura;data_atualizacao;data_resolucao;tempo_resolucao_min
```

Deste CSV o gold usa efetivamente três colunas: `mac`, `data_abertura` e
`tempo_resolucao_min`. As demais existem para manter compatibilidade com a Silver real.

O CSV simulado usa `sla` (a linha `SLA 4` é o ciclo completo), `data_abertura_teste`,
`tempo_teste_min`, `situacao_sla` e `origem`. Ele entra no cálculo quando `MODO_DEMO=true`.

### 2. MySQL (`buscar_dados_banco`)

| Consulta | O que retorna |
|---|---|
| `equipamento ⋈ hospital` | `mac`, `id_empresa`, `id_hospital`, `hospital` (vincula o chamado) |
| `sla_regra ⋈ sla_contrato` (`MTTR`, `LIMITE_ALERTAS`) | `id_empresa`, `id_hospital`, `tipo`, `limite` |

O limite de MTTR é convertido para número. **Apenas `MTTR` é usado** no JSON
(padrão de 90 minutos se a empresa não tiver regra); `LIMITE_ALERTAS` é consultado
mas não aparece no dashboard.

As empresas são descobertas a partir dos próprios dados de equipamentos e chamados
dentro de `transformar()`.

---

## Funções do arquivo

### Leitura e dados simulados

| Função | O que faz |
|---|---|
| `ler_silver()` | Busca o CSV real no S3 e devolve um `DataFrame`. Sem a chave, loga e devolve vazio. |
| `ler_simulados()` | O mesmo para `dados_simulados.csv`. |
| `preparar_simulados_para_gold(df_simulado)` | Filtra apenas `SLA 4`, renomeia `data_abertura_teste` → `data_abertura` e `tempo_teste_min` → `tempo_resolucao_min`, converte datas para `America/Sao_Paulo`, calcula `mes`, `dia` e `semana`, e zera (com `pd.NA`) o tempo dos chamados `Em andamento`. |
| `juntar_simulados(df_real)` | Marca os dados reais com `origem = "Real"` e, se `MODO_DEMO` estiver ligado, concatena os simulados preparados. Com `MODO_DEMO=false`, devolve só os reais. |

### Banco e cruzamento

| Função | O que faz |
|---|---|
| `buscar_dados_banco()` | Conecta no MySQL (`use_pure`, timeout 10 s), executa as duas consultas, fecha cursor/conexão e devolve `(equipamentos, regras)`. |
| `cruzar_dados(chamados, equipamentos)` | Normaliza os MACs (`strip().upper()`), remove nulos e faz `merge` **interno** por `mac`. Só chamados com equipamento cadastrado seguem em frente. |
| `calcular_tempos(df)` | Converte `data_abertura` com `format="mixed", utc=True`, descarta inválidas, converte para `America/Sao_Paulo` e deriva `mes` (`YYYY-MM`), `dia`, `semana` e `tempo_resolucao_min` numérico arredondado. |

### Auxiliares de cálculo

| Função | O que faz |
|---|---|
| `calcular_media(serie)` | Média dos valores não nulos, arredondada para inteiro; devolve `0` se a série estiver vazia. É o MTTR. |
| `abreviar_rotulo_mes(mes)` | `2026-11` → `Nov/2026`, usando `pd.Period` e `NOMES_MES`. |

### Cards e JSON final

| Função | O que faz |
|---|---|
| `gerar_hospitais(df, hospitais, mes_fechado, mes_base)` | Para cada hospital da empresa: `ocorrencias` e `mttrMin` do último mês fechado, e `variacao` em relação ao mês base. Inclui hospitais sem chamado. |
| `gerar_kpis(df, mes_atual, meta_sla_min, dia_corte, mes_atual_parcial)` | Monta o `resumo`: totais e variações de ocorrências e MTTR, textos de variação, dia de corte e destaques (hospital com mais ocorrências e com maior MTTR). |
| `gerar_periodos(df, meses_grafico, mes_atual, meta_sla_min)` | Monta as visões `Mensal` (3 meses) e `Semanal` (semanas 1 a 4 do mês atual), cada uma com `labels`, `ocorrencias`, `mttr` e `metaSla`. |
| `gerar_regressao(df, hospitais, meses_base)` | Com `np.polyfit`, ajusta uma reta sobre as contagens mensais de cada hospital e devolve dados reais, linha de tendência e previsão do mês atual. |
| `alimenta_dashboard(df, hospitais, meta_sla_min)` | Orquestra os quatro geradores acima: define `mes_atual`, `mes_fechado`, `mes_base`, `dia_corte`, `mes_atual_parcial` e o texto `comparacao`, e monta o dicionário final. |

### Orquestração

| Função | O que faz |
|---|---|
| `transformar()` | Executa o ETL completo: lê Silver + MySQL, cruza e calcula tempos, junta simulados, descobre as empresas, gera e grava um JSON por empresa no Gold. Não lança exceção por empresa: registra o erro e segue para a próxima. |
| `lambda_handler(event, context)` | Ponto de entrada da Lambda. Chama `transformar()` e devolve `{"statusCode": 200, "body": json.dumps(resultado)}`. Em caso de erro global, loga e relança. |

---

## Regras aplicadas

- **Mês de referência**: o mês mais recente dos chamados (ou o mês corrente, se não houver
  dados). Os cards comparam o **último mês fechado** com o **mês anterior a ele**.
- **Fuso horário**: datas em UTC são convertidas para `America/Sao_Paulo` antes de
  agrupar por mês/semana.
- **Semana**: `(dia - 1) // 7 + 1`, ou seja, dias 1–7 → semana 1, 8–14 → semana 2 etc.
  O gráfico semanal mostra `Sem. 1` a `Sem. 4` (`range(1, 5)`); dias 29–31 caem na
  semana 5 e não aparecem nesse gráfico.
- **MTTR**: média de `tempo_resolucao_min` ignorando nulos; chamados `Em andamento`
  dos simulados viram `pd.NA` e não entram na média.
- **Meta de SLA**: `sla_regra.tipo = 'MTTR'` da empresa; se não houver, usa **90 min**.
- **Hospitais**: a lista vem dos equipamentos cadastrados, mesmo para quem não teve
  chamado no período.
- **Arredondamento**: `int(round(...))` no MTTR, `round()` nos tempos e
  `round(float(...), 1)` na regressão.

---

## JSON final

| Chave no JSON | Conteúdo |
|---|---|
| `hospitais` | Lista com `id`, `nome`, `ocorrencias`, `mttrMin` e `variacao` |
| `resumo` | KPIs: metas, total/variação de ocorrências, MTTR/variação, destaques |
| `periodos` | `Mensal` (3 meses) e `Semanal` (4 semanas) com labels, ocorrências, MTTR e `metaSla` |
| `regressao` | Por hospital: 2 meses reais + linha de tendência + 1 mês previsto (`np.polyfit`) |
| `labelsRegressao` | Ex.: `Out/2026`, `Nov/2026`, `Dez/2026 (Prev.)` |
| `comparacao` | Texto do badge: `Out/2026 e Nov/2026` |

A gravação usa `json.dumps(..., ensure_ascii=False, allow_nan=False)` e
`s3.put_object(..., ContentType="application/json")`. O `transformar()` devolve um
resumo com `status`, `gold_geradas` e `empresas_com_erro`; quando não há equipamentos ou
chamados, devolve `sem equipamentos` / `sem chamados`.

---

## Execução (local x Lambda)

A execução usa estes parâmetros:

- entry point: `silver_to_gold_ginfra.lambda_handler`;
- runtime Python **3.12**, arquitetura **x86_64**;
- dependências empacotadas no zip: `pandas`, `numpy`, `mysql-connector-python` e
  `python-dateutil` (fixado em `2.9.0.post0` para não conflitar com o `botocore` da Lambda);
- `boto3` não é empacotado — já vem no runtime;
- build: `./build_lambda.sh`, que recria `pacote_lambda/` e gera
  `silver_to_gold_ginfra.zip` na raiz do repo;
- na Lambda: timeout **60 s**, memória **1024 MB** e as variáveis da seção
  **Configuração e ambiente**.



