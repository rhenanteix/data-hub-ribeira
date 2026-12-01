#!/usr/bin/env python3
"""
Load mock CSVs into bronze.raw_payloads using existing schema
Run: python3 load_mock_to_bronze.py
"""

import asyncio
import csv
import hashlib
import json
import sys
import os
sys.path.insert(0, '/app/src' if os.path.exists('/app/src') else '/Users/rhenan/ProjetosPessoais/data-hub-ribeira/src')

from ribeira_data_hub.core.database import SessionLocal
from sqlalchemy import text

CSV_FILES = [
    ('/app/mock/vale_do_ribeira/education_inep.csv', 'inep', 'censo_escolar', 'education'),
    ('/app/mock/vale_do_ribeira/employment_caged.csv', 'caged', 'caged_mensal', 'employment'),
    ('/app/mock/vale_do_ribeira/labor_rais.csv', 'rais', 'rais_anual', 'labor'),
    ('/app/mock/vale_do_ribeira/finance_siconfi.csv', 'siconfi', 'siconfi_bimestral', 'finance'),
    ('/app/mock/vale_do_ribeira/weather_inmet.csv', 'inmet', 'inmet_diario', 'weather'),
    ('/app/mock/vale_do_ribeira/tourism_turismo.csv', 'mtur', 'turismo_anual', 'tourism'),
]

async def load_csv_to_bronze(csv_path, source, dataset_ext_id, domain):
    async with SessionLocal() as session:
        # Create ingestion run
        run_result = await session.execute(text("""
            INSERT INTO ops.ingestion_runs (dataset_id, status, started_at)
            VALUES (NULL, 'running', now())
            RETURNING id
        """))
        run_id = run_result.scalar()
        
        records_inserted = 0
        records_failed = 0
        
        with open(csv_path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                # Build payload JSON
                payload = {k: v for k, v in row.items() if v != ''}
                
                # Create hash for deduplication
                payload_str = json.dumps(payload, sort_keys=True)
                payload_hash = hashlib.sha256(payload_str.encode()).hexdigest()
                
                # Extract municipality_code, year, month if present
                muni_code = payload.get('municipality_code')
                year = int(payload['year']) if payload.get('year') else None
                month = int(payload['month']) if payload.get('month') else None
                day = int(payload['day']) if payload.get('day') else None
                
                # Resource ID
                if day:
                    resource_id = f"{dataset_ext_id}_{year}_{month:02d}_{day:02d}"
                elif month:
                    resource_id = f"{dataset_ext_id}_{year}_{month:02d}"
                else:
                    resource_id = f"{dataset_ext_id}_{year}"
                
                # Insert into bronze.raw_payloads (existing schema)
                try:
                    await session.execute(text("""
                        INSERT INTO bronze.raw_payloads 
                        (run_id, url, params, content, checksum, collected_at)
                        VALUES (:run_id, :url, :params, :content, :checksum, now())
                        ON CONFLICT DO NOTHING
                    """), {
                        'run_id': run_id,
                        'url': f'mock://{source}/{resource_id}',
                        'params': json.dumps({'source': source, 'domain': domain, 'municipality': muni_code, 'year': year, 'month': month}),
                        'content': json.dumps(payload),
                        'checksum': payload_hash,
                    })
                    records_inserted += 1
                except Exception as e:
                    records_failed += 1
                    print(f"  Failed: {e}")
        
        # Update run status
        await session.execute(text("""
            UPDATE ops.ingestion_runs 
            SET status = :status, finished_at = now(), records_inserted = :inserted, records_invalid = :failed
            WHERE id = :run_id
        """), {
            'status': 'completed' if records_failed == 0 else 'partial',
            'inserted': records_inserted,
            'failed': records_failed,
            'run_id': run_id
        })
        
        await session.commit()
        print(f"  {domain}: {records_inserted} inserted, {records_failed} failed (run_id={run_id})")

async def main():
    print("Loading mock CSVs into bronze.raw_payloads...")
    for csv_path, source, dataset_ext_id, domain in CSV_FILES:
        if os.path.exists(csv_path):
            await load_csv_to_bronze(csv_path, source, dataset_ext_id, domain)
        else:
            print(f"  ⚠️ Not found: {csv_path}")
    print("\nDone!")

if __name__ == '__main__':
    asyncio.run(main())