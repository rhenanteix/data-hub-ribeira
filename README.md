# Ribeira Data Hub

> **Plataforma de Dados Abertos para o Vale do Ribeira** — Pipeline automatizado de coleta, transformação e publicação de indicadores municipais com arquitetura Medallion (Bronze/Silver/Gold).

[![Python](https://img.shields.io/badge/Python-3.12+-blue.svg)](https://python.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-green.svg)](https://fastapi.tiangolo.com)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16+-blue.svg)](https://postgresql.org)
[![Prefect](https://img.shields.io/badge/Prefect-2.x-orange.svg)](https://prefect.io)
[![Polars](https://img.shields.io/badge/Polars-1.16+-purple.svg)](https://pola.rs)
[![Docker](https://img.shields.io/badge/Docker-Compose-blue.svg)](https://docker.com)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

---

## 📋 Visão Geral

O **Ribeira Data Hub** é uma plataforma de engenharia de dados projetada para automatizar a coleta, processamento e disponibilização de indicadores socioeconômicos e territoriais dos municípios do Vale do Ribeira (SP), com foco inicial nos municípios-piloto **Registro (3542602)** e **Eldorado (3514809)**.

### Arquitetura Medallion

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           ARQUITETURA MEDALLION                               │
├──────────────────┬──────────────────┬──────────────────┬────────────────────┤
│      BRONZE      │      SILVER      │       GOLD       │     CATALOG        │
│  (Raw Ingestion) │ (Cleansed/Typed) │  (Business-Ready) │  (Metadata/Defs)  │
├──────────────────┼──────────────────┼──────────────────┼────────────────────┤
│ • IBGE Localidades     │ • Territórios      │ • Resumos Municipais  │ • Datasets        │
│ • IBGE Demografia      │ • Observações      │ • Indicadores Derivados│ • Indicadores    │
│ • IBGE Economia        │ • Revisões         │ • Comparações         │ • Fontes         │
│ • Cadastur (MTur)      │ • Turismo          │ • Perfis Econômicos   │ • Versões        │
└──────────────────┴──────────────────┴──────────────────┴────────────────────┘
```

---

## 📊 Status do Projeto

> Relatório consolidado do estado de implementação. Detalhes completos em [`STATUS.md`](STATUS.md).

| Item | Valor |
|------|-------|
| **Versão (código)** | 0.3.0 |
| **Versão (pyproject)** | 0.5.0 |
| **Pipelines implementados** | 11 (5 Bronze + 5 Silver + 1 Gold) |
| **Fluxos Prefect** | 9 |
| **Datasets no catálogo** | 19 |
| **Migrações Alembic** | 5 |
| **Routers da API** | 7 |
| **Municípios-piloto** | Registro (3542602), Eldorado (3514809) |
| **Status** | MVP funcional — em desenvolvimento |

### Progresso por Fase

| Fase | Item | Status |
|------|------|--------|
| Fase 01 | Estrutura base, API FastAPI, PostgreSQL | ✅ Concluído |
| Fase 02 | Pipelines Bronze/Silver (IBGE + Cadastur) | ✅ Concluído |
| Fase 03 | Camada Gold, indicadores derivados, espacial | ✅ Concluído |
| Fase 04 | Dashboard Web (Streamlit/React) | ⏳ Planejado |
| Fase 05 | API GraphQL | ⏳ Planejado |
| Fase 06 | ML: previsão de indicadores, detecção de anomalias | ⏳ Planejado |
| Fase 07 | Expansão para 22 municípios do Vale do Ribeira | ⏳ Planejado |
| Fase 08 | Integração DataSUS, RAIS, CAGED, INEP | ⏳ Planejado |

---

## 🚀 Início Rápido

### Pré-requisitos

- **Docker** 24+ e **Docker Compose** 2+
- **Python** 3.12+ (para desenvolvimento local)
- **uv** (gerenciador de pacotes rápido) — `pip install uv`

### Execução com Docker Compose (Recomendado)

```bash
# Clonar repositório
git clone <repo-url>
cd data-hub-ribeira

# Subir serviços (PostgreSQL + API)
docker compose -f compose.yaml up -d --build

# Verificar saúde
curl http://localhost:8000/health/live
curl http://localhost:8000/health/ready

# Acessar API docs
open http://localhost:8000/docs
```

### Desenvolvimento Local

```bash
# Instalar dependências
uv sync --frozen

# Configurar variáveis de ambiente
cp .env.example .env
# Editar .env com suas configurações

# Executar migrações
uv run alembic upgrade head

# Iniciar API em modo desenvolvimento
uv run uvicorn ribeira_data_hub.main:app --reload --port 8000
```

---

## 🏗️ Stack Tecnológica

| Camada | Tecnologia | Versão | Propósito |
|--------|------------|--------|-----------|
| **API** | FastAPI | 0.115+ | Framework web assíncrono, OpenAPI automático |
| **Database** | PostgreSQL | 16 | Armazenamento relacional, JSONB, schemas |
| **ORM** | SQLAlchemy | 2.0 | Async ORM, Core, migrações Alembic |
| **Orquestração** | Prefect | 2.x | Flows, tasks, deployments, schedules |
| **Processamento** | Polars | 1.16+ | DataFrames rápidos, expressões lazy |
| **Storage** | Filesystem / S3 | - | Backend abstraído (MinIO compatível) |
| **HTTP Client** | httpx | 0.27+ | Cliente assíncrono com retry/timeout |
| **Validação** | Pydantic | 2.9+ | Schemas, settings, serialização |
| **CLI** | Typer | 0.12+ | Interface de linha de comando rica |

---

## 📦 Estrutura do Projeto

```
data-hub-ribeira/
├── compose.yaml                 # Docker Compose (db + api)
├── Dockerfile                   # Imagem da API
├── pyproject.toml               # Configuração do projeto, deps, tools
├── .env.example                 # Template de variáveis de ambiente
├── alembic.ini                  # Configuração Alembic
├── migrations/                  # Migrações de banco
│   ├── env.py
│   └── versions/
│       ├── 0001_initial.py      # Schemas base, catálogo, municípios
│       ├── 0002_phase02.py      # Observações, indicadores, fontes
│       └── 0003_phase03.py      # Pipeline ops, medallion, gold
├── src/ribeira_data_hub/
│   ├── __init__.py              # Versão 0.3.0
│   ├── main.py                  # App FastAPI, lifespan, routers
│   ├── core/
│   │   ├── config.py            # Settings (Pydantic Settings)
│   │   ├── database.py          # Engine async, SessionLocal
│   │   └── logging.py           # Configuração de logs
│   ├── api/
│   │   └── routers/
│   │       ├── health.py        # /health/live, /health/ready
│   │       ├── municipalities.py # CRUD + compare + perfis
│   │       ├── indicators.py    # Indicadores, histórico, metadados
│   │       ├── datasets.py      # Freshness, datasets
│   │       ├── sources.py       # Fontes de dados
│   │       └── summary.py       # Resumos consolidados
│   ├── catalog/
│   │   └── datasets.py          # Definição de 17 datasets
│   ├── connectors/
│   │   ├── http_client.py       # Cliente HTTP com retry
│   │   ├── ibge.py              # IBGE API (Localidades, Agregados, SIDRA)
│   │   └── cadastur.py          # Cadastur (MTur) - turismo
│   ├── pipelines/
│   │   ├── __init__.py          # Registry, executor, bronze, silver, gold
│   │   ├── bronze/__init__.py   # 4 pipelines de ingestão
│   │   ├── silver/__init__.py   # 4 pipelines de transformação
│   │   ├── gold/__init__.py     # Consolidação + indicadores derivados
│   │   ├── schemas.py           # PipelineConfig, PipelineRun, etc.
│   │   ├── context.py           # PipelineContext (dataclass)
│   │   ├── exceptions.py        # Exceções customizadas
│   │   ├── models.py            # SQLAlchemy ORM (ops, bronze, silver, gold, catalog)
│   │   ├── registry.py          # PipelineRegistry (builtin + file)
│   │   └── executor.py          # PipelineExecutor (locks, dedup, layers)
│   ├── storage/
│   │   ├── base.py              # StorageBackend (ABC)
│   │   ├── s3.py                # S3StorageBackend (boto3)
│   │   ├── filesystem.py        # LocalFilesystemStorageBackend
│   │   ├── checksum.py          # SHA-256 streaming
│   │   └── service.py           # StorageService (factory, keys)
│   ├── orchestration/
│   │   ├── flows.py             # 7 Prefect flows
│   │   ├── tasks.py             # Tasks reutilizáveis
│   │   ├── deployments.py       # Deployment builders
│   │   ├── schedules.py         # Cron schedules
│   │   └── settings.py          # PrefectSettings
│   ├── monitoring/
│   │   ├── freshness.py         # Verificação de frescor
│   │   ├── reconciliation.py    # Reconciliação de contagens
│   │   └── execution.py         # Monitoramento de execuções
│   ├── quality/
│   │   ├── validators.py        # Validadores (território, período, numérico)
│   │   └── rules.py             # QualityRule, QualityRuleSet
│   ├── analytics/
│   │   ├── comparisons.py       # Comparação entre municípios
│   │   └── aggregations.py      # Indicadores derivados, últimas periods
│   └── cli.py                   # CLI Typer (pipelines, storage, gold, etc.)
└── tests/
    └── unit/test_basic.py       # Teste de importação
```

---

## 🔧 Pipelines Disponíveis

| Código | Nome | Camada | Fonte | Schedule | Descrição |
|--------|------|--------|-------|----------|-----------|
| `ibge-localities` | IBGE Localidades | Bronze | IBGE | Semanal (Dom 01h) | Municípios e hierarquias territoriais |
| `ibge-demography` | IBGE Demografia | Bronze | IBGE | Semanal (Seg 02h) | População, censo, área, densidade |
| `ibge-economy` | IBGE Economia | Bronze | IBGE | Semanal (Ter 02h) | PIB, PIB per capita, VAs setoriais |
| `cadastur-ingestion` | Cadastur Ingestion | Bronze | MTur | Semanal (Qua 02h) | Prestadores turísticos registrados |
| `ibge-localities` | Transform Localities | Silver | Bronze | - | Normalização de territórios |
| `ibge-demography` | Transform Demography | Silver | Bronze | - | Observações demográficas |
| `ibge-economy` | Transform Economy | Silver | Bronze | - | Observações econômicas |
| `cadastur-ingestion` | Transform Cadastur | Silver | Bronze | - | Prestadores de turismo |
| `gold-consolidation` | Gold Consolidation | Gold | Silver | Diário (04h) | Resumos, derivados, comparações |
| `freshness-check` | Freshness Check | Monitor | Interno | Diário (05h) | Dados desatualizados, gaps |
| `historical-backfill` | Historical Backfill | Util | Múltiplas | Manual | Coleta de períodos históricos |
| `snapshot-reprocessing` | Snapshot Reprocessing | Util | Bronze | Manual | Reprocessar snapshots existentes |

---

## 🖥️ CLI - Interface de Linha de Comando

```bash
# Listar pipelines
rdh pipelines list

# Executar pipeline (Bronze → Silver automático para pipelines de ingestão)
rdh pipelines run --code ibge-localities --municipalities 3542602,3514809

# Executar apenas camada específica
rdh pipelines run --code ibge-demography --municipalities 3542602

# Pipeline Gold
rdh pipelines run --code gold-consolidation

# Histórico de execuções
rdh pipelines history --code ibge-localities --limit 10

# Status de uma execução
rdh pipelines status --run-id 1

# Backfill histórico
rdh pipelines backfill --code ibge-demography --period 2020 --municipalities 3542602

# Reprocessar snapshot
rdh pipelines reprocess --snapshot-id 123 --dry-run

# Storage
rdh storage migrate --source-bucket bronze --dest-bucket bronze-archive
rdh storage verify --bucket bronze --sample 100

# Gold
rdh gold refresh --municipalities 3542602,3514809

# Freshness
rdh freshness check --dataset population_estimate

# Orquestração (Prefect)
rdh orchestration bootstrap
rdh orchestration register --all
```

---

## 🌐 API REST

### Base URL
```
http://localhost:8000/api/v1
```

### Endpoints Principais

#### Health Checks
```bash
GET /health/live      # Liveness probe
GET /health/ready     # Readiness probe (DB connectivity)
```

#### Municípios
```bash
GET /municipalities                           # Lista paginada
GET /municipalities/{code}                    # Detalhes do município
GET /municipalities/compare?codes=3542602,3514809  # Comparação
GET /municipalities/compare/metadata?codes=...   # Metadados de comparação
GET /municipalities/{code}/derived-indicators    # Indicadores derivados
GET /municipalities/{code}/economic-profile      # Perfil econômico
GET /municipalities/{code}/tourism-profile       # Perfil turístico
```

#### Indicadores
```bash
GET /indicators                               # Lista de indicadores
GET /indicators/{code}                        # Metadados do indicador
GET /indicators/{code}/history?territory=3542602  # Série histórica
GET /indicators/{code}/metadata               # Metadados completos
```

#### Datasets & Freshness
```bash
GET /datasets                                 # Catálogo de datasets
GET /datasets/{id}/freshness                  # Status de frescor
```

#### Fontes & Resumos
```bash
GET /sources                                  # Fontes de dados
GET /summary/municipality/{code}              # Resumo consolidado
```

### Exemplos de Uso

```bash
# Comparar dois municípios
curl "http://localhost:8000/api/v1/municipalities/compare?codes=3542602,3514809&indicators=population_estimate,municipality_gdp"

# Histórico de indicador
curl "http://localhost:8000/api/v1/indicators/population_estimate/history?territory=3542602"

# Perfil econômico
curl "http://localhost:8000/api/v1/municipalities/3542602/economic-profile"
```

---

## 🗄️ Banco de Dados - Esquemas

### Schemas Principais

| Schema | Tabelas | Propósito |
|--------|---------|-----------|
| `catalog` | `datasets`, `indicator_definitions`, `sources` | Metadados, definições, versionamento |
| `bronze` | `raw_payloads` | Snapshots brutos imutáveis (JSONB) |
| `silver` | `territories`, `observations`, `observation_revisions`, `tourism_providers`, `transformation_runs` | Dados limpos, tipados, versionados |
| `gold` | `publications`, `derived_indicators` | Dados prontos para consumo, agregados |
| `ops` | `pipeline_definitions`, `pipeline_runs`, `pipeline_task_runs`, `pipeline_checkpoints`, `pipeline_locks`, `reprocessing_runs`, `data_freshness`, `reconciliation_results` | Operações, auditoria, orquestração |

### Modelo de Identidade de Execução

```python
# Chave composta para deduplicação
identity = sha256(f"{pipeline_code}|{layer}|{territory_codes}|{reference_period}|{dataset}")[:32]
```

Permite execuções independentes por camada (Bronze/Silver/Gold) para o mesmo pipeline.

---

## 🔐 Variáveis de Ambiente

```bash
# Database
DATABASE_URL=postgresql+psycopg://rdh:rdh@db:5432/rdh

# Prefect
PREFECT_API_URL=http://host.docker.internal:4200/api

# Storage
STORAGE_BACKEND=filesystem          # ou "s3"
STORAGE_LOCAL_PATH=/tmp/ribeira-storage
STORAGE_S3_ENDPOINT_URL=http://minio:9000
STORAGE_S3_ACCESS_KEY=minioadmin
STORAGE_S3_SECRET_KEY=minioadmin
STORAGE_S3_REGION=us-east-1
STORAGE_S3_BUCKET=ribeira-data

# API
API_HOST=0.0.0.0
API_PORT=8000
LOG_LEVEL=INFO
```

---

## 🧪 Testes e Qualidade

```bash
# Testes unitários
uv run pytest tests/ -v

# Linting (ruff)
uv run ruff check src/
uv run ruff check --fix src/          # Auto-fix

# Type checking (mypy - se configurado)
uv run mypy src/
```

---

## 📊 Monitoramento e Operação

### Freshness Check
Verifica automaticamente:
- Datasets sem atualizações recentes
- Indicadores sem cobertura para municípios-piloto
- Fontes com falhas de coleta

### Reconciliação
Compara contagens entre camadas:
- Bronze → Silver (registros processados vs inseridos)
- Silver → Gold (observações vs publicações)

### Locks de Concorrência
Tabela `ops.pipeline_locks` garante execução serializada por identidade de pipeline.

---

## 🚢 Deploy em Produção

### Com Prefect Server
```bash
# Iniciar Prefect Server
prefect server start

# Registrar deployments
rdh orchestration bootstrap
rdh orchestration register --all

# Iniciar worker
prefect worker start -p default-agent
```

### Docker Compose Produção
```yaml
# compose.prod.yaml
services:
  db:
    image: postgres:16
    volumes:
      - pgdata:/var/lib/postgresql/data
    environment:
      POSTGRES_DB: rdh
      POSTGRES_USER: ${DB_USER}
      POSTGRES_PASSWORD: ${DB_PASSWORD}

  api:
    build: .
    environment:
      DATABASE_URL: postgresql+psycopg://${DB_USER}:${DB_PASSWORD}@db:5432/rdh
      PREFECT_API_URL: ${PREFECT_API_URL}
      STORAGE_BACKEND: s3
      STORAGE_S3_ENDPOINT_URL: ${S3_ENDPOINT}
      STORAGE_S3_ACCESS_KEY: ${S3_ACCESS_KEY}
      STORAGE_S3_SECRET_KEY: ${S3_SECRET_KEY}
    deploy:
      replicas: 2
```

---

## 📈 Roadmap

- [ ] **Fase 04** - Dashboard Web (Streamlit/React) para visualização
- [ ] **Fase 05** - API GraphQL para consultas flexíveis
- [ ] **Fase 06** - Machine Learning: previsão de indicadores, detecção de anomalias
- [ ] **Fase 07** - Expansão para todos os 22 municípios do Vale do Ribeira
- [ ] **Fase 08** - Integração com dados do DataSUS, RAIS, CAGED, INEP

---

## 🤝 Contribuição

1. Fork do repositório
2. Crie branch feature (`git checkout -b feature/nova-funcionalidade`)
3. Commit suas mudanças (`git commit -am 'Add: nova funcionalidade'`)
4. Push para branch (`git push origin feature/nova-funcionalidade`)
5. Abra Pull Request

### Padrões de Código
- **Formatação**: Ruff (line-length=100)
- **Tipagem**: Type hints obrigatórios em APIs públicas
- **Testes**: Cobertura mínima 80% para novos módulos
- **Commits**: Conventional Commits (`feat:`, `fix:`, `docs:`, `refactor:`)

---

## 📄 Licença

MIT License - veja [LICENSE](LICENSE) para detalhes.

---

## 🙋 Suporte

- **Issues**: [GitHub Issues](https://github.com/seu-usuario/data-hub-ribeira/issues)
- **Documentação**: `/docs` (Swagger UI em `/docs`, ReDoc em `/redoc`)
- **Logs**: `docker compose logs -f api`

---

**Desenvolvido com ❤️ para o Vale do Ribeira** — Transformando dados abertos em inteligência territorial.