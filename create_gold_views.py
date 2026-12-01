#!/usr/bin/env python3
"""
Create Gold materialized views for v2 domain summary endpoints (Vale do Ribeira only)
Run: python3 create_gold_views.py
"""

import asyncio
import sys
import os
sys.path.insert(0, '/app/src' if os.path.exists('/app/src') else '/Users/rhenan/ProjetosPessoais/data-hub-ribeira/src')

from ribeira_data_hub.core.database import SessionLocal
from sqlalchemy import text

# 22 Vale do Ribeira municipalities
VALE_CODES = [
    '3502705', '3505351', '3505401', '3509254', '3509908',
    '3514809', '3520301', '3520426', '3521200', '3522158',
    '3522653', '3523305', '3524600', '3526100', '3526209',
    '3529906', '3536208', '3537206', '3542602', '3542800',
    '3549953', '3551801'
]
VALE_CODES_SQL = "(" + ",".join(f"'{c}'" for c in VALE_CODES) + ")"

async def create_gold_views():
    async with SessionLocal() as session:
        print("Creating Gold materialized views (Vale do Ribeira only)...")
        
        # 1. Gold view: territory summary (aggregated by municipality)
        print("  Creating gold.territory_summary...")
        await session.execute(text(f"""
            CREATE MATERIALIZED VIEW IF NOT EXISTS gold.territory_summary AS
            WITH vale AS (
                SELECT * FROM territory.municipality_codes 
                WHERE code_ibge7 IN {VALE_CODES_SQL}
            )
            SELECT 
                t.code_ibge7 as municipality_code,
                t.name as municipality_name,
                t.uf,
                t.population as population_2022,
                t.area_km2,
                t.latitude,
                t.longitude,
                -- Latest year with data per domain
                COALESCE(edu.latest_year, emp.latest_year, lab.latest_year, fin.latest_year, wea.latest_year, tou.latest_year) as latest_year,
                -- Education indicators
                edu.escolas_total,
                edu.matriculas_total,
                edu.docentes_total,
                -- Employment indicators (latest month)
                emp.admissoes_latest,
                emp.desligamentos_latest,
                emp.saldo_latest,
                -- Labor indicators
                lab.vinculos_ativos,
                lab.salario_medio,
                -- Finance indicators (latest bimester)
                fin.receita_corrente_liquida,
                fin.despesa_total,
                fin.investimentos,
                -- Weather indicators (annual averages)
                wea.temp_media_anual,
                wea.precipitacao_total_anual,
                -- Tourism indicators
                tou.estabelecimentos_hospedagem,
                tou.leitos_total,
                tou.chegadas_turistas
            FROM vale t
            LEFT JOIN LATERAL (
                SELECT 
                    max(year) as latest_year,
                    max(CASE WHEN indicator_code = 'escolas_total' THEN value END) as escolas_total,
                    max(CASE WHEN indicator_code = 'matriculas_total' THEN value END) as matriculas_total,
                    max(CASE WHEN indicator_code = 'docentes_total' THEN value END) as docentes_total
                FROM domain.education_inep
                WHERE municipality_code = t.code_ibge7
            ) edu ON true
            LEFT JOIN LATERAL (
                SELECT 
                    max(year) as latest_year,
                    max(CASE WHEN indicator_code = 'admissoes' AND month = (SELECT max(month) FROM domain.employment_caged WHERE municipality_code = t.code_ibge7 AND year = (SELECT max(year) FROM domain.employment_caged WHERE municipality_code = t.code_ibge7)) THEN value END) as admissoes_latest,
                    max(CASE WHEN indicator_code = 'desligamentos' AND month = (SELECT max(month) FROM domain.employment_caged WHERE municipality_code = t.code_ibge7 AND year = (SELECT max(year) FROM domain.employment_caged WHERE municipality_code = t.code_ibge7)) THEN value END) as desligamentos_latest,
                    max(CASE WHEN indicator_code = 'saldo' AND month = (SELECT max(month) FROM domain.employment_caged WHERE municipality_code = t.code_ibge7 AND year = (SELECT max(year) FROM domain.employment_caged WHERE municipality_code = t.code_ibge7)) THEN value END) as saldo_latest
                FROM domain.employment_caged
                WHERE municipality_code = t.code_ibge7
            ) emp ON true
            LEFT JOIN LATERAL (
                SELECT 
                    max(year) as latest_year,
                    max(CASE WHEN indicator_code = 'vinculos_ativos' THEN value END) as vinculos_ativos,
                    max(CASE WHEN indicator_code = 'salario_medio' THEN value END) as salario_medio
                FROM domain.labor_rais
                WHERE municipality_code = t.code_ibge7
            ) lab ON true
            LEFT JOIN LATERAL (
                SELECT 
                    max(year) as latest_year,
                    max(CASE WHEN indicator_code = 'receita_corrente_liquida' AND period = (SELECT max(period) FROM domain.finance_siconfi WHERE municipality_code = t.code_ibge7 AND year = (SELECT max(year) FROM domain.finance_siconfi WHERE municipality_code = t.code_ibge7)) THEN value END) as receita_corrente_liquida,
                    max(CASE WHEN indicator_code = 'despesa_total' AND period = (SELECT max(period) FROM domain.finance_siconfi WHERE municipality_code = t.code_ibge7 AND year = (SELECT max(year) FROM domain.finance_siconfi WHERE municipality_code = t.code_ibge7)) THEN value END) as despesa_total,
                    max(CASE WHEN indicator_code = 'investimentos' AND period = (SELECT max(period) FROM domain.finance_siconfi WHERE municipality_code = t.code_ibge7 AND year = (SELECT max(year) FROM domain.finance_siconfi WHERE municipality_code = t.code_ibge7)) THEN value END) as investimentos
                FROM domain.finance_siconfi
                WHERE municipality_code = t.code_ibge7
            ) fin ON true
            LEFT JOIN LATERAL (
                SELECT 
                    max(year) as latest_year,
                    avg(CASE WHEN indicator_code = 'temperatura_media' THEN value END) as temp_media_anual,
                    sum(CASE WHEN indicator_code = 'precipitacao' THEN value END) as precipitacao_total_anual
                FROM domain.weather_inmet
                WHERE municipality_code = t.code_ibge7
            ) wea ON true
            LEFT JOIN LATERAL (
                SELECT 
                    max(year) as latest_year,
                    max(CASE WHEN indicator_code = 'estabelecimentos_hospedagem' THEN value END) as estabelecimentos_hospedagem,
                    max(CASE WHEN indicator_code = 'leitos_total' THEN value END) as leitos_total,
                    max(CASE WHEN indicator_code = 'chegadas_turistas' THEN value END) as chegadas_turistas
                FROM domain.tourism_turismo
                WHERE municipality_code = t.code_ibge7
            ) tou ON true
        """))
        
        # 2. Gold view: education domain summary
        print("  Creating gold.education_summary...")
        await session.execute(text(f"""
            CREATE MATERIALIZED VIEW IF NOT EXISTS gold.education_summary AS
            SELECT 
                municipality_code,
                year,
                max(CASE WHEN indicator_code = 'escolas_total' THEN value END) as escolas_total,
                max(CASE WHEN indicator_code = 'escolas_publicas' THEN value END) as escolas_publicas,
                max(CASE WHEN indicator_code = 'escolas_privadas' THEN value END) as escolas_privadas,
                max(CASE WHEN indicator_code = 'matriculas_total' THEN value END) as matriculas_total,
                max(CASE WHEN indicator_code = 'matriculas_ensino_fundamental' THEN value END) as matriculas_ensino_fundamental,
                max(CASE WHEN indicator_code = 'matriculas_ensino_medio' THEN value END) as matriculas_ensino_medio,
                max(CASE WHEN indicator_code = 'docentes_total' THEN value END) as docentes_total,
                max(CASE WHEN indicator_code = 'taxa_aprovacao' THEN value END) as taxa_aprovacao,
                max(CASE WHEN indicator_code = 'taxa_reprovacao' THEN value END) as taxa_reprovacao,
                max(CASE WHEN indicator_code = 'taxa_abandono' THEN value END) as taxa_abandono
            FROM domain.education_inep
            WHERE municipality_code IN {VALE_CODES_SQL}
            GROUP BY municipality_code, year
            ORDER BY municipality_code, year
        """))
        
        # 3. Gold view: employment domain summary
        print("  Creating gold.employment_summary...")
        await session.execute(text(f"""
            CREATE MATERIALIZED VIEW IF NOT EXISTS gold.employment_summary AS
            SELECT 
                municipality_code,
                year,
                month,
                max(CASE WHEN indicator_code = 'admissoes' THEN value END) as admissoes,
                max(CASE WHEN indicator_code = 'desligamentos' THEN value END) as desligamentos,
                max(CASE WHEN indicator_code = 'saldo' THEN value END) as saldo,
                max(CASE WHEN indicator_code = 'estoque' THEN value END) as estoque
            FROM domain.employment_caged
            WHERE municipality_code IN {VALE_CODES_SQL}
            GROUP BY municipality_code, year, month
            ORDER BY municipality_code, year, month
        """))
        
        # 4. Gold view: labor domain summary
        print("  Creating gold.labor_summary...")
        await session.execute(text(f"""
            CREATE MATERIALIZED VIEW IF NOT EXISTS gold.labor_summary AS
            SELECT 
                municipality_code,
                year,
                max(CASE WHEN indicator_code = 'vinculos_ativos' THEN value END) as vinculos_ativos,
                max(CASE WHEN indicator_code = 'salario_medio' THEN value END) as salario_medio,
                max(CASE WHEN indicator_code = 'horas_contratuais_medias' THEN value END) as horas_contratuais_medias,
                max(CASE WHEN indicator_code = 'grau_instrucao_medio' THEN value END) as grau_instrucao_medio,
                max(CASE WHEN indicator_code = 'idade_media' THEN value END) as idade_media
            FROM domain.labor_rais
            WHERE municipality_code IN {VALE_CODES_SQL}
            GROUP BY municipality_code, year
            ORDER BY municipality_code, year
        """))
        
        # 5. Gold view: finance domain summary
        print("  Creating gold.finance_summary...")
        await session.execute(text(f"""
            CREATE MATERIALIZED VIEW IF NOT EXISTS gold.finance_summary AS
            SELECT 
                municipality_code,
                year,
                period,
                max(CASE WHEN indicator_code = 'receita_corrente_liquida' THEN value END) as receita_corrente_liquida,
                max(CASE WHEN indicator_code = 'receita_total' THEN value END) as receita_total,
                max(CASE WHEN indicator_code = 'despesa_total' THEN value END) as despesa_total,
                max(CASE WHEN indicator_code = 'despesa_pessoal' THEN value END) as despesa_pessoal,
                max(CASE WHEN indicator_code = 'investimentos' THEN value END) as investimentos,
                max(CASE WHEN indicator_code = 'divida_consolidada' THEN value END) as divida_consolidada,
                max(CASE WHEN indicator_code = 'resultado_primario' THEN value END) as resultado_primario
            FROM domain.finance_siconfi
            WHERE municipality_code IN {VALE_CODES_SQL}
            GROUP BY municipality_code, year, period
            ORDER BY municipality_code, year, period
        """))
        
        # 6. Gold view: weather domain summary (annual)
        print("  Creating gold.weather_summary...")
        await session.execute(text(f"""
            CREATE MATERIALIZED VIEW IF NOT EXISTS gold.weather_summary AS
            SELECT 
                municipality_code,
                year,
                avg(CASE WHEN indicator_code = 'temperatura_media' THEN value END) as temp_media_anual,
                avg(CASE WHEN indicator_code = 'temperatura_maxima' THEN value END) as temp_maxima_anual,
                avg(CASE WHEN indicator_code = 'temperatura_minima' THEN value END) as temp_minima_anual,
                sum(CASE WHEN indicator_code = 'precipitacao' THEN value END) as precipitacao_total_anual,
                avg(CASE WHEN indicator_code = 'umidade_relativa' THEN value END) as umidade_media_anual,
                avg(CASE WHEN indicator_code = 'velocidade_vento' THEN value END) as vento_media_anual
            FROM domain.weather_inmet
            WHERE municipality_code IN {VALE_CODES_SQL}
            GROUP BY municipality_code, year
            ORDER BY municipality_code, year
        """))
        
        # 7. Gold view: tourism domain summary
        print("  Creating gold.tourism_summary...")
        await session.execute(text(f"""
            CREATE MATERIALIZED VIEW IF NOT EXISTS gold.tourism_summary AS
            SELECT 
                municipality_code,
                year,
                max(CASE WHEN indicator_code = 'estabelecimentos_hospedagem' THEN value END) as estabelecimentos_hospedagem,
                max(CASE WHEN indicator_code = 'leitos_total' THEN value END) as leitos_total,
                max(CASE WHEN indicator_code = 'chegadas_turistas' THEN value END) as chegadas_turistas,
                max(CASE WHEN indicator_code = 'pernoites_turistas' THEN value END) as pernoites_turistas,
                max(CASE WHEN indicator_code = 'taxa_ocupacao' THEN value END) as taxa_ocupacao,
                max(CASE WHEN indicator_code = 'receita_turismo' THEN value END) as receita_turismo
            FROM domain.tourism_turismo
            WHERE municipality_code IN {VALE_CODES_SQL}
            GROUP BY municipality_code, year
            ORDER BY municipality_code, year
        """))
        
        # 8. Gold view: domain summary unified (for v2 /domain/summary endpoint)
        print("  Creating gold.domain_summary_unified...")
        await session.execute(text(f"""
            CREATE MATERIALIZED VIEW IF NOT EXISTS gold.domain_summary_unified AS
            SELECT 
                o.territory_code as municipality_code,
                t.name as municipality_name,
                o.reference_period::date as period,
                o.indicator_code,
                o.value,
                o.unit,
                o.value_status,
                o.dimensions->>'domain' as domain,
                o.dimensions as metadata
            FROM silver.observations o
            JOIN territory.municipality_codes t ON t.code_ibge7 = o.territory_code
            WHERE o.value_status = 'validated'
            AND o.territory_code IN {VALE_CODES_SQL}
            ORDER BY o.territory_code, o.indicator_code, o.reference_period
        """))
        
        # Create indexes on materialized views
        print("  Creating indexes on materialized views...")
        await session.execute(text("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_gold_territory_summary_muni 
            ON gold.territory_summary (municipality_code)
        """))
        await session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_gold_education_summary_muni_year 
            ON gold.education_summary (municipality_code, year)
        """))
        await session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_gold_employment_summary_muni_year_month 
            ON gold.employment_summary (municipality_code, year, month)
        """))
        await session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_gold_labor_summary_muni_year 
            ON gold.labor_summary (municipality_code, year)
        """))
        await session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_gold_finance_summary_muni_year_period 
            ON gold.finance_summary (municipality_code, year, period)
        """))
        await session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_gold_weather_summary_muni_year 
            ON gold.weather_summary (municipality_code, year)
        """))
        await session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_gold_tourism_summary_muni_year 
            ON gold.tourism_summary (municipality_code, year)
        """))
        await session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_gold_domain_summary_unified_muni_domain 
            ON gold.domain_summary_unified (municipality_code, domain)
        """))
        
        await session.commit()
        print("  ✅ All Gold materialized views created!")
        
        # Verify
        result = await session.execute(text("""
            SELECT matviewname FROM pg_matviews WHERE schemaname = 'gold'
        """))
        views = [row[0] for row in result]
        print(f"\nCreated views: {views}")
        
        # Verify counts
        for view in views:
            count = await session.execute(text(f"SELECT count(*) FROM gold.{view}"))
            print(f"  gold.{view}: {count.scalar()} rows")

if __name__ == '__main__':
    asyncio.run(create_gold_views())