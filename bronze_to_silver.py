#!/usr/bin/env python3
"""
Transform bronze.raw_payloads → domain.* tables + silver.observations
Run: python3 bronze_to_silver.py
"""

import asyncio
import json
import sys
import os
sys.path.insert(0, '/app/src' if os.path.exists('/app/src') else '/Users/rhenan/ProjetosPessoais/data-hub-ribeira/src')

from ribeira_data_hub.core.database import SessionLocal
from sqlalchemy import text

async def transform_bronze_to_silver():
    async with SessionLocal() as session:
        print("Transforming bronze → silver/domain...")
        
        # 1. EDUCATION → domain.education_inep
        # Unique: (municipality_code, year, indicator_code)
        # Columns: id, municipality_code, year, indicator_code, indicator_name, value, unit, source_dataset, source_period, metadata, ingested_at
        print("  Processing education...")
        result = await session.execute(text("""
            SELECT content, params->>'municipality' as muni_code, 
                   (params->>'year')::int as year
            FROM bronze.raw_payloads
            WHERE params->>'domain' = 'education'
        """))
        for row in result:
            content = row.content
            muni = content.get('municipality_code') or row.muni_code
            year = content.get('year') or row.year
            if not muni or not year:
                continue
            
            indicator = content.get('indicator')
            value = content.get('value')
            unit = content.get('unit')
            source_ds = content.get('source_dataset')
            source_period = content.get('source_period')
            
            if indicator and value is not None:
                await session.execute(text("""
                    INSERT INTO domain.education_inep 
                    (municipality_code, year, indicator_code, indicator_name, value, unit, source_dataset, source_period)
                    VALUES (:muni, :year, :indicator, :indicator, :value, :unit, :source_ds, :source_period)
                    ON CONFLICT (municipality_code, year, indicator_code) DO UPDATE SET
                        value = EXCLUDED.value,
                        unit = EXCLUDED.unit,
                        source_dataset = EXCLUDED.source_dataset,
                        source_period = EXCLUDED.source_period
                """), {
                    'muni': muni, 'year': year, 'indicator': indicator,
                    'value': float(value) if value else None, 'unit': unit, 'source_ds': source_ds,
                    'source_period': source_period
                })
        
        # 2. EMPLOYMENT → domain.employment_caged
        # Unique: (municipality_code, year, month, indicator_code, category, subcategory)
        print("  Processing employment...")
        result = await session.execute(text("""
            SELECT content, params->>'municipality' as muni_code,
                   (params->>'year')::int as year, (params->>'month')::int as month
            FROM bronze.raw_payloads
            WHERE params->>'domain' = 'employment'
        """))
        for row in result:
            content = row.content
            muni = content.get('municipality_code') or row.muni_code
            year = content.get('year') or row.year
            month = content.get('month') or row.month
            if not muni or not year or not month:
                continue
            
            indicator = content.get('indicator')
            value = content.get('value')
            unit = content.get('unit')
            source_ds = content.get('source_dataset')
            category = content.get('category', 'geral')
            subcategory = content.get('subcategory', 'total')
            source_period = content.get('source_period')
            
            if indicator and value is not None:
                await session.execute(text("""
                    INSERT INTO domain.employment_caged 
                    (municipality_code, year, month, indicator_code, indicator_name, value, unit, source_dataset, category, subcategory, source_period)
                    VALUES (:muni, :year, :month, :indicator, :indicator, :value, :unit, :source_ds, :category, :subcategory, :source_period)
                    ON CONFLICT (municipality_code, year, month, indicator_code, category, subcategory) DO UPDATE SET
                        value = EXCLUDED.value,
                        unit = EXCLUDED.unit,
                        source_dataset = EXCLUDED.source_dataset
                """), {
                    'muni': muni, 'year': year, 'month': month,
                    'indicator': indicator, 'value': float(value) if value else None, 'unit': unit, 'source_ds': source_ds,
                    'category': category, 'subcategory': subcategory, 'source_period': source_period
                })
        
        # 3. LABOR → domain.labor_rais
        # Unique: (municipality_code, year, indicator_code, category, subcategory)
        print("  Processing labor...")
        result = await session.execute(text("""
            SELECT content, params->>'municipality' as muni_code,
                   (params->>'year')::int as year
            FROM bronze.raw_payloads
            WHERE params->>'domain' = 'labor'
        """))
        for row in result:
            content = row.content
            muni = content.get('municipality_code') or row.muni_code
            year = content.get('year') or row.year
            if not muni or not year:
                continue
            
            indicator = content.get('indicator')
            value = content.get('value')
            unit = content.get('unit')
            source_ds = content.get('source_dataset')
            category = content.get('category', 'geral')
            subcategory = content.get('subcategory', 'total')
            source_period = content.get('source_period')
            
            if indicator and value is not None:
                await session.execute(text("""
                    INSERT INTO domain.labor_rais 
                    (municipality_code, year, indicator_code, indicator_name, value, unit, source_dataset, category, subcategory, source_period)
                    VALUES (:muni, :year, :indicator, :indicator, :value, :unit, :source_ds, :category, :subcategory, :source_period)
                    ON CONFLICT (municipality_code, year, indicator_code, category, subcategory) DO UPDATE SET
                        value = EXCLUDED.value,
                        unit = EXCLUDED.unit,
                        source_dataset = EXCLUDED.source_dataset
                """), {
                    'muni': muni, 'year': year, 'indicator': indicator,
                    'value': float(value) if value else None, 'unit': unit, 'source_ds': source_ds,
                    'category': category, 'subcategory': subcategory, 'source_period': source_period
                })
        
        # 4. FINANCE → domain.finance_siconfi
        # Unique: (municipality_code, year, period, indicator_code, account_code)
        print("  Processing finance...")
        result = await session.execute(text("""
            SELECT content, params->>'municipality' as muni_code,
                   (params->>'year')::int as year, params->>'period' as period
            FROM bronze.raw_payloads
            WHERE params->>'domain' = 'finance'
        """))
        for row in result:
            content = row.content
            muni = content.get('municipality_code') or row.muni_code
            year = content.get('year') or row.year
            period = content.get('period') or row.period
            if not muni or not year or not period:
                continue
            
            # Convert bimester like "1b", "2b" to integer
            period_int = int(period.replace('b', '')) if isinstance(period, str) and 'b' in period else int(period)
            
            indicator = content.get('indicator')
            value = content.get('value')
            unit = content.get('unit')
            source_ds = content.get('source_dataset')
            account_code = content.get('account_code', '0000')
            account_name = content.get('account_name')
            source_period = content.get('source_period')
            
            if indicator and value is not None:
                await session.execute(text("""
                    INSERT INTO domain.finance_siconfi 
                    (municipality_code, year, period, indicator_code, indicator_name, value, unit, source_dataset, account_code, account_name, source_period)
                    VALUES (:muni, :year, :period, :indicator, :indicator, :value, :unit, :source_ds, :account_code, :account_name, :source_period)
                    ON CONFLICT (municipality_code, year, period, indicator_code, account_code) DO UPDATE SET
                        value = EXCLUDED.value,
                        unit = EXCLUDED.unit,
                        source_dataset = EXCLUDED.source_dataset
                """), {
                    'muni': muni, 'year': year, 'period': period_int,
                    'indicator': indicator, 'value': float(value) if value else None, 'unit': unit, 'source_ds': source_ds,
                    'account_code': account_code, 'account_name': account_name, 'source_period': source_period
                })
        
        # 5. WEATHER → domain.weather_inmet
        # Unique: (municipality_code, year, month, day, indicator_code, station_code)
        print("  Processing weather...")
        result = await session.execute(text("""
            SELECT content, params->>'municipality' as muni_code,
                   (params->>'year')::int as year, (params->>'month')::int as month, (params->>'day')::int as day
            FROM bronze.raw_payloads
            WHERE params->>'domain' = 'weather'
        """))
        for row in result:
            content = row.content
            muni = content.get('municipality_code') or row.muni_code
            year = content.get('year') or row.year
            month = content.get('month') or row.month
            day = content.get('day') or row.day
            if not muni or not year or not month or not day:
                continue
            
            indicator = content.get('indicator')
            value = content.get('value')
            unit = content.get('unit')
            source_ds = content.get('source_dataset')
            station_code = content.get('station_code', 'A001')
            source_period = content.get('source_period')
            
            if indicator and value is not None:
                await session.execute(text("""
                    INSERT INTO domain.weather_inmet 
                    (municipality_code, year, month, day, indicator_code, indicator_name, value, unit, source_dataset, station_code, source_period)
                    VALUES (:muni, :year, :month, :day, :indicator, :indicator, :value, :unit, :source_ds, :station_code, :source_period)
                    ON CONFLICT (municipality_code, year, month, day, indicator_code, station_code) DO UPDATE SET
                        value = EXCLUDED.value,
                        unit = EXCLUDED.unit,
                        source_dataset = EXCLUDED.source_dataset
                """), {
                    'muni': muni, 'year': year, 'month': month, 'day': day,
                    'indicator': indicator, 'value': float(value) if value else None, 'unit': unit, 'source_ds': source_ds,
                    'station_code': station_code, 'source_period': source_period
                })
        
        # 6. TOURISM → domain.tourism_turismo
        # Unique: (municipality_code, year, indicator_code, category, subcategory)
        print("  Processing tourism...")
        result = await session.execute(text("""
            SELECT content, params->>'municipality' as muni_code,
                   (params->>'year')::int as year
            FROM bronze.raw_payloads
            WHERE params->>'domain' = 'tourism'
        """))
        for row in result:
            content = row.content
            muni = content.get('municipality_code') or row.muni_code
            year = content.get('year') or row.year
            if not muni or not year:
                continue
            
            indicator = content.get('indicator')
            value = content.get('value')
            unit = content.get('unit')
            source_ds = content.get('source_dataset')
            category = content.get('category', 'geral')
            subcategory = content.get('subcategory', 'total')
            source_period = content.get('source_period')
            
            if indicator and value is not None:
                await session.execute(text("""
                    INSERT INTO domain.tourism_turismo 
                    (municipality_code, year, indicator_code, indicator_name, value, unit, source_dataset, category, subcategory, source_period)
                    VALUES (:muni, :year, :indicator, :indicator, :value, :unit, :source_ds, :category, :subcategory, :source_period)
                    ON CONFLICT (municipality_code, year, indicator_code, category, subcategory) DO UPDATE SET
                        value = EXCLUDED.value,
                        unit = EXCLUDED.unit,
                        source_dataset = EXCLUDED.source_dataset
                """), {
                    'muni': muni, 'year': year, 'indicator': indicator,
                    'value': float(value) if value else None, 'unit': unit, 'source_ds': source_ds,
                    'category': category, 'subcategory': subcategory, 'source_period': source_period
                })
        
        # 7. Also populate silver.observations for unified queries
        print("  Populating silver.observations (unified)...")
        domains_indicators = {
            'education': ('education_inep', False),
            'employment': ('employment_caged', True),
            'labor': ('labor_rais', False),
            'finance': ('finance_siconfi', False),
            'weather': ('weather_inmet', True),
            'tourism': ('tourism_turismo', False)
        }
        
        for domain, (table, has_month) in domains_indicators.items():
            # Insert into silver.observations
            if has_month:
                period_expr = "year::text || '-' || LPAD(month::text, 2, '0') || '-01'"
            else:
                period_expr = "year::text || '-01-01'"
            
            await session.execute(text(f"""
                INSERT INTO silver.observations 
                (territory_code, indicator_code, reference_period, value, raw_value, unit, value_status, dimensions, run_id)
                SELECT DISTINCT ON (municipality_code, indicator_code, reference_period)
                    municipality_code as territory_code,
                    indicator_code,
                    {period_expr} as reference_period,
                    value, value::text as raw_value, unit, 'validated' as value_status, 
                    jsonb_build_object('domain', '{domain}') as dimensions,
                    2 as run_id
                FROM domain.{table}
                ORDER BY municipality_code, indicator_code, reference_period, value DESC
                ON CONFLICT (territory_code, indicator_code, reference_period, dimensions) DO UPDATE SET
                    value = EXCLUDED.value,
                    raw_value = EXCLUDED.raw_value,
                    unit = EXCLUDED.unit,
                    value_status = EXCLUDED.value_status
            """))
        
        await session.commit()
        print("  ✅ All domains transformed!")

        # Verify counts
        for domain, (table, has_month) in domains_indicators.items():
            count = await session.execute(text(f"SELECT count(*) FROM domain.{table}"))
            print(f"    domain.{table}: {count.scalar()} records")

if __name__ == '__main__':
    asyncio.run(transform_bronze_to_silver())