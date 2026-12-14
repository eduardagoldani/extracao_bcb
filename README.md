# BR-DSGE-Mix — Módulo de Extração e Disponibilização de Dados Brutos

Implementação do subsistema de extração e disponibilização de dados macroeconômicos brutos do projeto **BR-DSGE-Mix**, conforme especificado no **SRS (ISO/IEC/IEEE 29148:2018)** (`FR-01`, `FR-02`, Seção 3.2) e no **SDD (IEEE Std 1016-2009)** (Seções 2.1.1, 3.1 e 3.2).

> **Escopo:** Este módulo cobre **exclusivamente** a extração automatizada das APIs oficiais (**BCB/SGS** e **IBGE/SIDRA**), persistência em cache local verificado (`data/raw/` em JSON + CSV), registro de metadados e auditoria em SQLite (`data/br_dsge.sqlite`) e disponibilização programática dos dados brutos sem transformações econométricas.

## Estrutura do Módulo

```text
.
├── data/
│   ├── raw/                          # Snapshots brutos verificados (.json e .csv)
│   └── br_dsge.sqlite                # Catálogo de séries, registro de snapshots e logs de auditoria
├── src/
│   └── br_dsge_mix/
│       └── data/
│           ├── catalog.py            # Catálogo canônico BCB/SGS e IBGE/SIDRA + schema RawSeries
│           ├── database.py           # Persistência SQLite + leitura/gravação atômica com SHA-256
│           ├── ingestion.py          # Clientes HTTP BCB/SGS (fatiamento <=5 anos) e IBGE/SIDRA + CLI
│           └── provider.py           # Camada de disponibilização de dados brutos (RawDataProvider)
├── tests/
│   └── test_ingestion.py             # Testes unitários e de integração mockada (APIs, cache e SQLite)
└── pyproject.toml
```

## Séries Catalogadas (Janela 2008Q1–2026Q4)

| Código | Fonte | Frequência | Domínio | Descrição |
| :--- | :--- | :---: | :--- | :--- |
| `BCB-432` | BCB/SGS | Diária | Monetária | Meta Selic definida pelo Copom (% a.a.) |
| `BCB-4189` | BCB/SGS | Mensal | Monetária | Selic acumulada no mês anualizada base 252 (% a.a.) |
| `BCB-433` | BCB/SGS | Mensal | Inflação | IPCA — variação percentual mensal (% a.m.) |
| `BCB-4449` | BCB/SGS | Mensal | Inflação | IPCA — preços monitorados/administrados (% a.m.) |
| `BCB-11428` | BCB/SGS | Mensal | Inflação | IPCA — preços livres/mercado (% a.m.) |
| `BCB-13762` | BCB/SGS | Mensal | Fiscal | Dívida Bruta do Governo Geral (% PIB, met. 2008) |
| `BCB-4513` | BCB/SGS | Mensal | Fiscal | Dívida Líquida do Setor Público (% PIB, consolidado) |
| `BCB-5793` | BCB/SGS | Mensal | Fiscal | Resultado Primário acumulado 12 meses (% PIB, consolidado) |
| `IBGE-1620-90707` | IBGE/SIDRA | Trimestral | Contas Nacionais | PIB a preços de mercado — índice de volume s/ ajuste sazonal |
| `IBGE-1620-93404` | IBGE/SIDRA | Trimestral | Contas Nacionais | Consumo das famílias — índice de volume s/ ajuste sazonal |
| `IBGE-1620-93406` | IBGE/SIDRA | Trimestral | Contas Nacionais | Formação Bruta de Capital Fixo (FBCF) — índice de volume s/ ajuste sazonal |
| `IBGE-1620-93405` | IBGE/SIDRA | Trimestral | Contas Nacionais | Consumo da administração pública — índice de volume s/ ajuste sazonal |

## Uso

### 1. Extração via Linha de Comando (CLI)

```bash
# Listar catálogo de séries registradas
PYTHONPATH=src python3 -m br_dsge_mix.data.ingestion --list-catalog

# Extrair todas as séries (2008-01-01 a 2026-12-31) com fallback automático para cache local (FR-01 + FR-02)
PYTHONPATH=src python3 -m br_dsge_mix.data.ingestion

# Extrair apenas um subconjunto de séries
PYTHONPATH=src python3 -m br_dsge_mix.data.ingestion --series BCB-432 BCB-433 IBGE-1620-90707

# Modo estritamente offline (lê apenas snapshots verificados em data/raw/)
PYTHONPATH=src python3 -m br_dsge_mix.data.ingestion --offline
```

Se instalado com `pip install -e .`, o comando `br-dsge-extract` também fica disponível diretamente.

### 2. Consumo Programático (Disponibilização de Dados Brutos)

```python
from br_dsge_mix.data import RawDataProvider, SeriesDomain

provider = RawDataProvider(raw_dir="data/raw", db_path="data/br_dsge.sqlite")

# Consultar catálogo e status de disponibilidade em cache
catalog_df = provider.list_available_series()

# Obter uma série bruta (cache-first com verificação SHA-256; busca na API se ausente)
selic_df = provider.get_dataframe("BCB-432")

# Obter todas as séries fiscais brutas em suas frequências nativas
fiscal_raw = provider.get_dataset(domain=SeriesDomain.FISCAL)

# Exportar manifesto JSON auditável dos snapshots locais
manifest = provider.export_manifest("data/raw/manifest.json")
```

## Testes

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
# ou com pytest instalado:
pytest -v
```
