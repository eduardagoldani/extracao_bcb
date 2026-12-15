# BR-DSGE-Mix — Módulo de Extração e Disponibilização de Dados Brutos

Subsistema de extração automatizada e disponibilização de séries macroeconômicas brutas do projeto **BR-DSGE-Mix**, conforme especificado no **SRS (ISO/IEC/IEEE 29148:2018)** (`FR-01`, `FR-02`, Seção 3.2) e no **SDD (IEEE Std 1016-2009)** (Seções 2.1.1, 3.1 e 3.2).

> **Escopo deste módulo:** Extração das APIs oficiais (**BCB/SGS** e **IBGE/SIDRA**), persistência em cache local verificado (`data/raw/` em JSON + CSV), registro de metadados/auditoria em SQLite (`data/br_dsge.sqlite`) e disponibilização programática via `RawDataProvider`.
>
> **Nenhuma transformação econométrica é aplicada aqui.** Dessazonalização, trimestralização, filtro HP, primeiras diferenças, remoção de média e exportação para `.parquet`/`.mat` pertencem ao módulo de pré-processamento (`src/br_dsge_mix/data/preprocessing.py` — `FR-03`), que consome diretamente as séries disponibilizadas por este módulo.

---

## Sumário

1. [Guia Passo a Passo (Equipe de Tratamento)](#1-guia-passo-a-passo-equipe-de-tratamento)
2. [Colunas Finais Presentes no Dataset](#2-colunas-finais-presentes-no-dataset)
3. [Explicação dos Códigos das Séries](#3-explicação-dos-códigos-das-séries)
4. [Exemplos de Consumo no Pré-processamento (`FR-03`)](#4-exemplos-de-consumo-no-pré-processamento-fr-03)
5. [Pontos de Atenção Econométricos](#5-pontos-de-atenção-econométricos)
6. [Referência da CLI (`br-dsge-extract`)](#6-referência-da-cli-br-dsge-extract)
7. [Estrutura do Repositório, SQLite e Testes](#7-estrutura-do-repositório-sqlite-e-testes)

---

## 1. Guia Passo a Passo (Equipe de Tratamento)

### Passo 1 — Clonar e preparar o ambiente Python (≥ 3.12)

```bash
git clone https://github.com/eduardagoldani/extracao_bcb.git
cd extracao_bcb

python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

### Passo 2 — Baixar os dados brutos (popular `data/raw/` e `data/br_dsge.sqlite`)

```bash
br-dsge-extract
```

Esse comando baixa as **12 séries oficiais** na janela `2008-01-01` a `2026-12-31` (`2008Q1–2026Q4`), grava os snapshots verificados `.json` e `.csv` em `data/raw/` e registra os metadados no SQLite `data/br_dsge.sqlite`. Se alguma API estiver indisponível, o módulo faz fallback automático para o cache local (`FR-02`).

*(Sem `pip install -e .`, execute `PYTHONPATH=src python3 -m br_dsge_mix.data.ingestion`.)*

### Passo 3 — Conferir se todas as séries estão prontas para uso offline

```bash
br-dsge-extract --offline
```

Se todas as linhas exibirem `[OK]`, os snapshots estão íntegros (SHA-256 verificado) e prontos para o pré-processamento sem depender de internet.

### Passo 4 — Carregar as séries no seu script de tratamento (`preprocessing.py`)

```python
from br_dsge_mix.data import RawDataProvider

provider = RawDataProvider(raw_dir="data/raw", db_path="data/br_dsge.sqlite")
provider.require_offline_ready()  # garante integridade antes de rodar o tratamento

dataset = provider.get_dataset(allow_api_fetch=False)  # dict[series_code -> DataFrame]
```

### Passo 5 — Salvar apenas os resultados tratados em `data/processed/`

- **Nunca edite** os arquivos em `data/raw/` manualmente — qualquer alteração em `data/raw/*.json` invalida o hash SHA-256 e gera `CacheIntegrityError`.
- Grave as séries já dessazonalizadas, trimestralizadas e filtradas em `data/processed/` (`.parquet` / `.mat`), preservando `data/raw/` intacto para replicação (`NFR-03`).

### Solução Rápida de Problemas (Troubleshooting)

| Erro / Situação | Causa provável | Como resolver |
| :--- | :--- | :--- |
| `ModuleNotFoundError: No module named 'br_dsge_mix'` | Pacote não instalado no venv | Rode `pip install -e .` ou prefixe o comando com `PYTHONPATH=src` |
| `CacheNotFoundError` | `data/raw/` ainda não foi populado | Rode `br-dsge-extract` com acesso à internet |
| `CacheIntegrityError` | Arquivo `.json` em `data/raw/` foi alterado ou corrompido | Rebaixe a série com `br-dsge-extract --series <CODIGO>` |
| `KeyError: Unknown series_code` | Código digitado fora do padrão | Confira os códigos exatos com `br-dsge-extract --list-catalog` |

---

## 2. Colunas Finais Presentes no Dataset

O método `provider.get_dataset()` retorna um dicionário `dict[str, pd.DataFrame]` mapeando cada `series_code` para o seu `DataFrame` bruto. Todas as séries entregues via `RawDataProvider` seguem exatamente o mesmo conjunto de **8 colunas finais**:

### 2.1 Colunas Finais do DataFrame (`get_dataframe()` / `get_dataset()`)

| # | Coluna | Tipo | Obrigatória | Descrição | Exemplo (BCB) | Exemplo (IBGE) |
| :-: | :--- | :--- | :---: | :--- | :--- | :--- |
| 1 | `series_code` | `str` | Sim | Código canônico único da série no projeto | `BCB-433` | `IBGE-1620-90707` |
| 2 | `period` | `str` | Sim | Período padronizado e ordenado (`YYYY-MM-DD` no BCB; `YYYYQ#` no IBGE) | `2008-01-01` | `2008Q1` |
| 3 | `raw_period` | `str` | Sim | Período bruto exatamente como veio da API oficial | `01/01/2008` | `200801` |
| 4 | `value` | `float` (`NaN` se ausente) | Pode ser `NaN` | Valor numérico bruto (ponto decimal normalizado, sem transformações) | `0.54` | `138.45` |
| 5 | `frequency` | `str` | Sim | Frequência nativa de divulgação (`D` = diária, `M` = mensal, `Q` = trimestral) | `M` | `Q` |
| 6 | `unit` | `str` | Sim | Unidade de medida oficial da série | `% a.m.` | `Índice (1995=100)` |
| 7 | `source_origin` | `str` | Sim | Origem da leitura atual (`api` ou `local_cache`) | `local_cache` | `local_cache` |
| 8 | `retrieval_timestamp` | `str` | Sim | Timestamp UTC (ISO-8601) da última extração bem-sucedida na API | `2026-12-15T11:00:00+00:00` | `2026-12-15T11:00:02+00:00` |

#### Exemplo visual da tabela entregue (`provider.get_dataframe("BCB-433").head(2)`)

| series_code | period | raw_period | value | frequency | unit | source_origin | retrieval_timestamp |
| :--- | :--- | :--- | ---: | :---: | :--- | :--- | :--- |
| `BCB-433` | `2008-01-01` | `01/01/2008` | `0.54` | `M` | `% a.m.` | `local_cache` | `2026-12-15T11:00:00+00:00` |
| `BCB-433` | `2008-02-01` | `01/02/2008` | `0.49` | `M` | `% a.m.` | `local_cache` | `2026-12-15T11:00:00+00:00` |

#### Exemplo visual da tabela entregue (`provider.get_dataframe("IBGE-1620-90707").head(2)`)

| series_code | period | raw_period | value | frequency | unit | source_origin | retrieval_timestamp |
| :--- | :--- | :--- | ---: | :---: | :--- | :--- | :--- |
| `IBGE-1620-90707` | `2008Q1` | `200801` | `138.45` | `Q` | `Índice (1995=100)` | `local_cache` | `2026-12-15T11:00:02+00:00` |
| `IBGE-1620-90707` | `2008Q2` | `200802` | `141.00` | `Q` | `Índice (1995=100)` | `local_cache` | `2026-12-15T11:00:02+00:00` |

### 2.2 Colunas Finais dos Arquivos CSV (`data/raw/<SERIES_CODE>.csv`)

Quem optar por ler os arquivos CSV diretamente encontrará **3 colunas**:

| Coluna | Tipo | Descrição |
| :--- | :--- | :--- |
| `period` | `str` | Período padronizado (`YYYY-MM-DD` ou `YYYYQ#`) |
| `raw_period` | `str` | Período original da API (`DD/MM/YYYY` ou `YYYYQQ`) |
| `value` | `float` (vazio se ausente) | Valor numérico bruto |

Exemplo de `data/raw/BCB-433.csv`:
```csv
period,raw_period,value
2008-01-01,01/01/2008,0.54
2008-02-01,01/02/2008,0.49
```

### 2.3 Colunas do Catálogo (`provider.list_available_series()`)

Ao chamar `provider.list_available_series()`, retorna-se um DataFrame com **13 colunas** de metadados (join de `series_catalog` + `raw_snapshots` no SQLite):

`series_code`, `provider`, `domain`, `frequency`, `unit`, `name_pt`, `name_en`, `retrieval_timestamp`, `start_period`, `end_period`, `row_count`, `checksum_sha256`, `has_snapshot`.

---

## 3. Explicação dos Códigos das Séries

Os códigos canônicos do projeto seguem dois padrões explícitos para permitir rastreabilidade direta até a fonte oficial:

### 3.1 Padrão BCB/SGS — `BCB-<CODIGO_SGS>`

Cada código corresponde diretamente ao identificador oficial no **Sistema Gerenciador de Séries Temporais (SGS)** do Banco Central do Brasil:
`https://api.bcb.gov.br/dados/serie/bcdata.sgs.<CODIGO_SGS>/dados?formato=json`

*(Nota técnica: como o BCB limita consultas de séries diárias a janelas de até 10 anos, o extrator fatia automaticamente o período `2008–2026` em blocos de 5 anos, deduplica e ordena cronologicamente.)*

#### Política Monetária (`domain = "monetary"`)
- **`BCB-432`** *(Diária, `% a.a.`)* — **Meta Selic definida pelo Copom**. Taxa básica de juros instrumento de política monetária (citada no SDD §3.1).
- **`BCB-4189`** *(Mensal, `% a.a.`)* — **Taxa Selic acumulada no mês anualizada (base 252)**. Taxa efetiva mensalizada; alternativa/complemento conveniente à `BCB-432` para agregação trimestral sem ruído de dias úteis.

#### Inflação (`domain = "inflation"`)
- **`BCB-433`** *(Mensal, `% a.m.`)* — **IPCA cheio** (variação percentual mensal, citada no SDD §3.1). Índice oficial do regime de metas de inflação no Brasil.
- **`BCB-4449`** *(Mensal, `% a.m.`)* — **IPCA — Preços monitorados (administrados)**. Parcela do IPCA composta por tarifas e preços regulados/contratuais (energia, combustíveis, planos de saúde etc.), essencial para decomposição da dinâmica inflacionária brasileira.
- **`BCB-11428`** *(Mensal, `% a.m.`)* — **IPCA — Itens livres (preços de mercado)**. Parcela sensível ao hiato do produto e à taxa de juros (política monetária).

#### Política Fiscal (`domain = "fiscal"`)
- **`BCB-13762`** *(Mensal, `% PIB`)* — **Dívida Bruta do Governo Geral — DBGG (% PIB, metodologia a partir de 2008)**. Escolhida especificamente por coincidir com o início da janela amostral (`2008Q1–2026Q4`) e ser a referência principal de sustentabilidade fiscal no Brasil.
- **`BCB-4513`** *(Mensal, `% PIB`)* — **Dívida Líquida do Setor Público — DLSP (% PIB, consolidado)**. Medida líquida (descontando reservas internacionais e ativos financeiros do setor público).
- **`BCB-5793`** *(Mensal, `% PIB`)* — **NFSP sem desvalorização cambial — Resultado Primário acumulado em 12 meses (% PIB, setor público consolidado)**. Principal instrumento/indicador da regra fiscal (atenção à convenção de sinal descrita na Seção 5).

---

### 3.2 Padrão IBGE/SIDRA — `IBGE-<TABELA>-<CATEGORIA>`

Cada código identifica exatamente a tabela e a categoria da classificação oficial nas **Contas Nacionais Trimestrais (SCNT)** via API do IBGE/SIDRA:
`https://apisidra.ibge.gov.br/values/t/1620/n1/all/v/583/p/all/c11255/<CATEGORIA>`

- **`1620`** → Tabela do SIDRA: *Série encadeada do índice de volume trimestral (Base: média 1995 = 100), **sem ajuste sazonal***.
- **`n1/all`** → Nível territorial 1 (Brasil).
- **`v/583`** → Variável 583 (Número-índice de volume trimestral).
- **`c11255`** → Classificação *Setores e subsetores* (ótica da despesa / demanda agregada).

#### Contas Nacionais Trimestrais (`domain = "national_accounts"`)
- **`IBGE-1620-90707`** *(Trimestral, `Índice 1995=100`)* — Categoria `90707`: **Produto Interno Bruto (PIB) a preços de mercado**.
- **`IBGE-1620-93404`** *(Trimestral, `Índice 1995=100`)* — Categoria `93404`: **Despesa de consumo das famílias** ($C_t$).
- **`IBGE-1620-93406`** *(Trimestral, `Índice 1995=100`)* — Categoria `93406`: **Formação Bruta de Capital Fixo — FBCF** (investimento, $I_t$).
- **`IBGE-1620-93405`** *(Trimestral, `Índice 1995=100`)* — Categoria `93405`: **Despesa de consumo da administração pública** (gasto do governo, $G_t$).

### 3.3 Tabela Resumo das 12 Séries

| Código | Fonte | Freq. | Formato `period` | Unidade | Domínio | Papel no DSGE |
| :--- | :--- | :---: | :--- | :--- | :--- | :--- |
| `BCB-432` | BCB/SGS | `D` | `YYYY-MM-DD` | `% a.a.` | `monetary` | Taxa básica de juros (Meta Selic) |
| `BCB-4189` | BCB/SGS | `M` | `YYYY-MM-DD` | `% a.a.` | `monetary` | Taxa Selic efetiva mensal anualizada |
| `BCB-433` | BCB/SGS | `M` | `YYYY-MM-DD` | `% a.m.` | `inflation` | Inflação cheia (IPCA) |
| `BCB-4449` | BCB/SGS | `M` | `YYYY-MM-DD` | `% a.m.` | `inflation` | Inflação de preços administrados |
| `BCB-11428` | BCB/SGS | `M` | `YYYY-MM-DD` | `% a.m.` | `inflation` | Inflação de preços livres |
| `BCB-13762` | BCB/SGS | `M` | `YYYY-MM-DD` | `% PIB` | `fiscal` | Dívida Pública Bruta (DBGG) |
| `BCB-4513` | BCB/SGS | `M` | `YYYY-MM-DD` | `% PIB` | `fiscal` | Dívida Pública Líquida (DLSP) |
| `BCB-5793` | BCB/SGS | `M` | `YYYY-MM-DD` | `% PIB` | `fiscal` | Resultado Primário 12m (NFSP) |
| `IBGE-1620-90707` | IBGE/SIDRA | `Q` | `YYYYQ#` | `Índice (1995=100)` | `national_accounts` | PIB real (índice de volume) |
| `IBGE-1620-93404` | IBGE/SIDRA | `Q` | `YYYYQ#` | `Índice (1995=100)` | `national_accounts` | Consumo real das famílias |
| `IBGE-1620-93406` | IBGE/SIDRA | `Q` | `YYYYQ#` | `Índice (1995=100)` | `national_accounts` | Investimento real (FBCF) |
| `IBGE-1620-93405` | IBGE/SIDRA | `Q` | `YYYYQ#` | `Índice (1995=100)` | `national_accounts` | Consumo real do governo |

---

## 4. Exemplos de Consumo no Pré-processamento (`FR-03`)

### 4.1 Carregar por domínio ou subconjunto

```python
from br_dsge_mix.data import RawDataProvider, SeriesDomain

provider = RawDataProvider(raw_dir="data/raw", db_path="data/br_dsge.sqlite")

# Todas as 12 séries em um dicionário {codigo: DataFrame}
dataset = provider.get_dataset(allow_api_fetch=False)

# Apenas um domínio específico
fiscais = provider.get_dataset(domain=SeriesDomain.FISCAL, allow_api_fetch=False)
inflacao = provider.get_dataset(domain=SeriesDomain.INFLATION, allow_api_fetch=False)
contas_nacionais = provider.get_dataset(domain=SeriesDomain.NATIONAL_ACCOUNTS, allow_api_fetch=False)

# Uma série individual
pib_df = provider.get_dataframe("IBGE-1620-90707", allow_api_fetch=False)
```

### 4.2 Consolidar em formato longo (único DataFrame) ou preparar índices temporais

```python
import pandas as pd
from br_dsge_mix.data import RawDataProvider

provider = RawDataProvider(raw_dir="data/raw", db_path="data/br_dsge.sqlite")
dataset = provider.get_dataset(allow_api_fetch=False)

# (a) Concatenar todas as séries em um único DataFrame em formato longo (long format)
raw_long_df = pd.concat(dataset.values(), ignore_index=True)

# (b) Montar painel trimestral bruto das 4 Contas Nacionais (formato largo / wide)
cnt_codes = ["IBGE-1620-90707", "IBGE-1620-93404", "IBGE-1620-93406", "IBGE-1620-93405"]
cnt_wide = pd.concat(
    [
        dataset[c].assign(quarter=pd.PeriodIndex(dataset[c]["period"], freq="Q"))
        .set_index("quarter")["value"]
        .rename(c)
        for c in cnt_codes
    ],
    axis=1,
)

# (c) Converter uma série do BCB (diária ou mensal) para DatetimeIndex antes de trimestralizar
ipca = dataset["BCB-433"].copy()
ipca["date"] = pd.to_datetime(ipca["period"])
ipca_ts = ipca.set_index("date")["value"]
```

### 4.3 Leitura direta dos CSVs (Pandas, R ou Octave/MATLAB)

```python
import pandas as pd
df_selic = pd.read_csv("data/raw/BCB-432.csv", parse_dates=["period"])
df_pib = pd.read_csv("data/raw/IBGE-1620-90707.csv")
```

---

## 5. Pontos de Atenção Econométricos

1. **Frequências mistas:** `BCB-432` é diária (`D`), as demais séries do BCB são mensais (`M`) e as do IBGE são trimestrais (`Q`). A conversão para o grid trimestral `2008Q1–2026Q4` (média, fim de período ou taxa composta no trimestre, conforme `DOMAIN.md`) é responsabilidade de `preprocessing.py`.
2. **Contas Nacionais sem ajuste sazonal:** As 4 séries do IBGE vêm propositalmente da Tabela `1620` (sem ajuste sazonal), para que a dessazonalização exigida em `FR-03` seja aplicada de maneira explícita e reprodutível no pipeline de tratamento.
3. **Convenção de sinal do Resultado Primário (`BCB-5793`):** A série `5793` é a **NFSP** (*Necessidade de Financiamento do Setor Público* — resultado primário acumulado 12m, % PIB). Na convenção oficial do BCB, **valores positivos representam déficit primário** e **valores negativos representam superávit primário**. Caso o modelo DSGE defina superávit primário como positivo, inverta o sinal (`-value`) durante o pré-processamento.
4. **Inflação mensal (`BCB-433`, `BCB-4449`, `BCB-11428`):** Os valores são variações percentuais **mensais** (`% a.m.`). Para inflação trimestral, componha os 3 meses do trimestre:
   $$\pi_q = \left(\prod_{m=1}^{3}\left(1 + \frac{\pi_m}{100}\right) - 1\right) \times 100$$
5. **Valores ausentes:** Marcadores textuais da API do IBGE (`"-"`, `".."`, `"..."`, `"X"`) já são padronizados para `NaN` na coluna `value`.
6. **Períodos ainda não publicados:** A janela padrão vai até `2026-12-31` (`2026Q4`); meses ou trimestres ainda não divulgados pelos órgãos oficiais simplesmente não constarão no vetor retornado (sem extrapolação nem preenchimento artificial).

---

## 6. Referência da CLI (`br-dsge-extract`)

```bash
# Listar todas as 12 séries cadastradas
br-dsge-extract --list-catalog

# Extrair todas as séries (2008-01-01 a 2026-12-31) com fallback automático para cache local (FR-01 + FR-02)
br-dsge-extract

# Extrair apenas um subconjunto de séries ou janela customizada
br-dsge-extract --series BCB-432 BCB-433 IBGE-1620-90707 --start 2008-01-01 --end 2026-12-31

# Ler/validar estritamente os snapshots locais verificados, sem acesso à internet
br-dsge-extract --offline

# Falhar imediatamente se a API estiver indisponível (desativa o fallback FR-02)
br-dsge-extract --no-fallback

# Customizar caminhos de saída
br-dsge-extract --raw-dir data/raw --db-path data/br_dsge.sqlite
```

---

## 7. Estrutura do Repositório, SQLite e Testes

```text
.
├── data/
│   ├── raw/                          # Snapshots brutos verificados (.json e .csv)
│   └── br_dsge.sqlite                # Metadados, catálogo e logs de auditoria (gerado na extração)
├── src/
│   └── br_dsge_mix/
│       └── data/
│           ├── catalog.py            # Catálogo canônico (12 séries) + schema imutável RawSeries
│           ├── database.py           # SQLite + persistência atômica JSON/CSV com SHA-256
│           ├── ingestion.py          # Clientes BCB/SGS (fatiamento <=5 anos) e IBGE/SIDRA + CLI
│           └── provider.py           # Camada de disponibilização RawDataProvider
├── tests/
│   └── test_ingestion.py             # Testes unitários e de integração mockada
└── pyproject.toml
```

### Tabelas do SQLite (`data/br_dsge.sqlite`)

O SQLite guarda **metadados e auditoria** (os vetores de observações ficam em `data/raw/`):
- `series_catalog`: `series_code`, `provider`, `name_pt`, `name_en`, `domain`, `frequency`, `unit`, `api_params_json`, `description`, `updated_at`
- `raw_snapshots`: `series_code`, `retrieval_timestamp`, `source_origin`, `start_period`, `end_period`, `row_count`, `checksum_sha256`, `json_path`, `csv_path`, `updated_at`
- `ingestion_runs`: `id`, `run_id`, `series_code`, `started_at`, `finished_at`, `status`, `source_origin`, `row_count`, `error_message`

### Executar os testes

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
# ou com pytest instalado:
pytest -v
```
