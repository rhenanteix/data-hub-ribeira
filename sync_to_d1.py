#!/usr/bin/env python3
"""
Export Gold materialized views to CSV for Cloudflare D1 import (Vale do Ribeira only)
Run: python3 sync_to_d1.py
"""

import asyncio
import csv
import os
import sys
sys.path.insert(0, '/app/src' if os.path.exists('/app/src') else '/Users/rhenan/ProjetosPessoais/data-hub-ribeira/src')

from ribeira_data_hub.core.database import SessionLocal
from sqlalchemy import text

OUTPUT_DIR = '/tmp/d1_export'

# 22 Vale do Ribeira municipalities
VALE_CODES = [
    '3502705', '3505351', '3505401', '3509254', '3509908',
    '3514809', '3520301', '3520426', '3521200', '3522158',
    '3522653', '3523305', '3524600', '3526100', '3526209',
    '3529906', '3536208', '3537206', '3542602', '3542800',
    '3549953', '3551801'
]
VALE_CODES_SQL = "(" + ",".join(f"'{c}'" for c in VALE_CODES) + ")"

TABLES = [
    ('gold.territory_summary', 'territory_summary.csv'),
    ('gold.education_summary', 'education_summary.csv'),
    ('gold.employment_summary', 'employment_summary.csv'),
    ('gold.labor_summary', 'labor_summary.csv'),
    ('gold.finance_summary', 'finance_summary.csv'),
    ('gold.weather_summary', 'weather_summary.csv'),
    ('gold.tourism_summary', 'tourism_summary.csv'),
    ('gold.domain_summary_unified', 'domain_summary_unified.csv'),
]

async def export_tables():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    async with SessionLocal() as session:
        for table, filename in TABLES:
            print(f"Exporting {table}...")
            result = await session.execute(text(f"SELECT * FROM {table} WHERE municipality_code IN {VALE_CODES_SQL}"))
            rows = result.fetchall()
            
            if not rows:
                print(f"  ⚠️  No data in {table}")
                continue
            
            columns = result.keys()
            filepath = os.path.join(OUTPUT_DIR, filename)
            
            with open(filepath, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow(columns)
                for row in rows:
                    writer.writerow(row)
            
            print(f"  ✅ {len(rows)} rows → {filepath}")

        # Also export territory codes for resolver (only Vale do Ribeira)
        print("Exporting territory.municipality_codes (Vale do Ribeira only)...")
        result = await session.execute(text(f"""
            SELECT code_ibge7, code_ibge6, name, uf, population, area_km2, latitude, longitude
            FROM territory.municipality_codes WHERE is_active = true AND code_ibge7 IN {VALE_CODES_SQL}
        """))
        rows = result.fetchall()
        columns = result.keys()
        filepath = os.path.join(OUTPUT_DIR, 'municipality_codes.csv')
        with open(filepath, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(columns)
            for row in rows:
                writer.writerow(row)
        print(f"  ✅ {len(rows)} rows → {filepath}")

    print(f"\nAll files in {OUTPUT_DIR}")
    print("Import to D1:")
    for _, filename in TABLES + [('territory.municipality_codes', 'municipality_codes.csv')]:
        print(f"  wrangler d1 execute ribeira-data --file={OUTPUT_DIR}/{filename}")

if __name__ == '__main__':
    asyncio.run(export_tables())