-- Cloudflare D1 Schema for Ribeira Data Hub Edge Cache
-- Run: wrangler d1 migrations apply ribeira-data

-- Territory codes (for resolver)
CREATE TABLE municipality_codes (
  code_ibge7 TEXT PRIMARY KEY,
  code_ibge6 TEXT,
  name TEXT NOT NULL,
  uf TEXT NOT NULL,
  population INTEGER,
  area_km2 REAL,
  latitude REAL,
  longitude REAL,
  is_active INTEGER DEFAULT 1
);
CREATE INDEX idx_municipality_codes_name ON municipality_codes(name);
CREATE INDEX idx_municipality_codes_uf ON municipality_codes(uf);

-- Gold territory summary (pre-aggregated per municipality)
CREATE TABLE territory_summary (
  municipality_code TEXT PRIMARY KEY,
  municipality_name TEXT,
  uf TEXT,
  population_2022 INTEGER,
  area_km2 REAL,
  latitude REAL,
  longitude REAL,
  latest_year INTEGER,
  escolas_total REAL,
  matriculas_total REAL,
  docentes_total REAL,
  admissoes_latest REAL,
  desligamentos_latest REAL,
  saldo_latest REAL,
  vinculos_ativos REAL,
  salario_medio REAL,
  receita_corrente_liquida REAL,
  despesa_total REAL,
  investimentos REAL,
  temp_media_anual REAL,
  precipitacao_total_anual REAL,
  estabelecimentos_hospedagem REAL,
  leitos_total REAL,
  chegadas_turistas REAL
);
CREATE INDEX idx_territory_summary_uf ON territory_summary(uf);

-- Domain summaries (wide format for fast edge reads)
CREATE TABLE education_summary (
  municipality_code TEXT,
  year INTEGER,
  escolas_total REAL,
  escolas_publicas REAL,
  escolas_privadas REAL,
  matriculas_total REAL,
  matriculas_ensino_fundamental REAL,
  matriculas_ensino_medio REAL,
  docentes_total REAL,
  taxa_aprovacao REAL,
  taxa_reprovacao REAL,
  taxa_abandono REAL,
  PRIMARY KEY (municipality_code, year)
);

CREATE TABLE employment_summary (
  municipality_code TEXT,
  year INTEGER,
  month INTEGER,
  admissoes REAL,
  desligamentos REAL,
  saldo REAL,
  estoque REAL,
  PRIMARY KEY (municipality_code, year, month)
);

CREATE TABLE labor_summary (
  municipality_code TEXT,
  year INTEGER,
  vinculos_ativos REAL,
  salario_medio REAL,
  horas_contratuais_medias REAL,
  grau_instrucao_medio REAL,
  idade_media REAL,
  PRIMARY KEY (municipality_code, year)
);

CREATE TABLE finance_summary (
  municipality_code TEXT,
  year INTEGER,
  period INTEGER,
  receita_corrente_liquida REAL,
  receita_total REAL,
  despesa_total REAL,
  despesa_pessoal REAL,
  investimentos REAL,
  divida_consolidada REAL,
  resultado_primario REAL,
  PRIMARY KEY (municipality_code, year, period)
);

CREATE TABLE weather_summary (
  municipality_code TEXT,
  year INTEGER,
  temp_media_anual REAL,
  temp_maxima_anual REAL,
  temp_minima_anual REAL,
  precipitacao_total_anual REAL,
  umidade_media_anual REAL,
  vento_media_anual REAL,
  PRIMARY KEY (municipality_code, year)
);

CREATE TABLE tourism_summary (
  municipality_code TEXT,
  year INTEGER,
  estabelecimentos_hospedagem REAL,
  leitos_total REAL,
  chegadas_turistas REAL,
  pernoites_turistas REAL,
  taxa_ocupacao REAL,
  receita_turismo REAL,
  PRIMARY KEY (municipality_code, year)
);

-- Unified observations (for /domain/summary endpoint)
CREATE TABLE domain_summary_unified (
  municipality_code TEXT,
  municipality_name TEXT,
  period TEXT,
  indicator_code TEXT,
  value REAL,
  unit TEXT,
  value_status TEXT,
  domain TEXT,
  metadata TEXT,
  PRIMARY KEY (municipality_code, indicator_code, period, domain)
);
CREATE INDEX idx_domain_summary_unified_muni_domain ON domain_summary_unified(municipality_code, domain);