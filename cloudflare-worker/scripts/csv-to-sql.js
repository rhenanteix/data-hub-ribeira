#!/usr/bin/env node
/**
 * Convert CSV exports to D1-compatible SQL INSERT statements (no transactions)
 * Usage: node scripts/csv-to-sql.js <csv-file> <table-name> > output.sql
 */

import fs from 'fs';
import path from 'path';

const file = process.argv[2];
const table = process.argv[3];

if (!file || !table) {
  console.error('Usage: node csv-to-sql.js <csv-file> <table-name>');
  process.exit(1);
}

const content = fs.readFileSync(file, 'utf-8');
const lines = content.trim().split('\n');
const headers = lines[0].split(',').map(h => h.trim());
const rows = lines.slice(1);

console.log(`-- Generated from ${path.basename(file)}`);

for (const line of rows) {
  const values = line.split(',').map(v => {
    const trimmed = v.trim();
    if (trimmed === '' || trimmed.toLowerCase() === 'null') return 'NULL';
    if (/^\d+$/.test(trimmed) || /^\d+\.\d+$/.test(trimmed)) return trimmed;
    return `'${trimmed.replace(/'/g, "''")}'`;
  });
  console.log(`INSERT OR REPLACE INTO ${table} (${headers.join(', ')}) VALUES (${values.join(', ')});`);
}