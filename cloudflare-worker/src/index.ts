import { Hono } from 'hono';
import { cors } from 'hono/cors';
import { HTTPException } from 'hono/http-exception';

type Env = {
  DB: D1Database;
};

const app = new Hono<{ Bindings: Env }>();

app.use('*', cors({
  origin: ['https://ribeira.tech', 'http://localhost:3000'],
  allowMethods: ['GET', 'POST', 'OPTIONS'],
  allowHeaders: ['Content-Type', 'X-API-Key'],
  maxAge: 86400,
}));

// API Key validation (simple in-memory for edge; in prod use KV)
const VALID_KEYS = new Set([
  'rdh_edge_key_12345', // dev key
]);

async function validateKey(c: any) {
  const key = c.req.header('X-API-Key');
  if (!key || !VALID_KEYS.has(key)) {
    throw new HTTPException(401, { message: 'Invalid or missing API key' });
  }
  return key;
}

// Simple accent normalization for search
function normalize(text: string): string {
  return text
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '') // Remove diacritics
    .toLowerCase();
}

// --- Territory Resolve ---
app.post('/v2/territory/resolve', async (c) => {
  await validateKey(c);
  const { value, type = 'auto' } = await c.req.json();
  
  if (!value) {
    throw new HTTPException(400, { message: 'value is required' });
  }

  const normValue = normalize(value);

  // Exact match by code
  if (/^\d{7}$/.test(value)) {
    const result = await c.env.DB.prepare(
      'SELECT code_ibge7 as code, name, uf FROM municipality_codes WHERE code_ibge7 = ? AND is_active = 1'
    ).bind(value).first();
    if (result) return c.json({ input_type: 'code', input_value: value, resolved_code: result.code, resolved_name: result.name, resolved_uf: result.uf, resolution_type: 'exact', confidence: 1.0, alternatives: [] });
  }

  // Try exact match by normalized name
  const all = await c.env.DB.prepare(
    'SELECT code_ibge7 as code, name, uf FROM municipality_codes WHERE is_active = 1'
  ).all();
  
  // Find exact match (normalized)
  for (const row of all.results) {
    if (normalize(row.name) === normValue) {
      return c.json({ input_type: 'name', input_value: value, resolved_code: row.code, resolved_name: row.name, resolved_uf: row.uf, resolution_type: 'exact', confidence: 1.0, alternatives: [] });
    }
  }

  // Fuzzy match (normalized contains)
  const matches = all.results
    .filter((row: any) => normalize(row.name).includes(normValue))
    .slice(0, 5);
  
  if (matches.length > 0) {
    const [best, ...alts] = matches;
    return c.json({
      input_type: 'name',
      input_value: value,
      resolved_code: best.code,
      resolved_name: best.name,
      resolved_uf: best.uf,
      resolution_type: 'fuzzy',
      confidence: 0.7,
      alternatives: alts.map((a: any) => ({ code: a.code, name: a.name, uf: a.uf }))
    });
  }

  return c.json({ input_type: 'name', input_value: value, resolved_code: null, resolved_name: null, resolved_uf: null, resolution_type: 'none', confidence: 0, alternatives: [] });
});

// --- Domain Summary ---
app.get('/v2/domain/summary/:code', async (c) => {
  await validateKey(c);
  const code = c.req.param('code').padStart(7, '0');
  const year = c.req.query('year');

  let where = 'municipality_code = ?';
  const params: any[] = [code];
  if (year) { where += ' AND year = ?'; params.push(parseInt(year)); }

  const domains = [
    { name: 'education', table: 'education_summary', cols: ['escolas_total', 'matriculas_total', 'docentes_total'] },
    { name: 'employment', table: 'employment_summary', cols: ['admissoes', 'desligamentos', 'saldo'] },
    { name: 'labor', table: 'labor_summary', cols: ['vinculos_ativos', 'salario_medio'] },
    { name: 'finance', table: 'finance_summary', cols: ['receita_corrente_liquida', 'despesa_total', 'investimentos'] },
    { name: 'weather', table: 'weather_summary', cols: ['temp_media_anual', 'precipitacao_total_anual'] },
    { name: 'tourism', table: 'tourism_summary', cols: ['estabelecimentos_hospedagem', 'leitos_total', 'chegadas_turistas'] },
  ];

  const summary: Record<string, any> = { municipality_code: code };

  for (const d of domains) {
    const cols = d.cols.map(c => `MAX(CASE WHEN indicator_code = ? THEN value END) as ${c}`).join(', ');
    const indicators = d.cols.map(c => c.replace('_', ' ')).join(',');
    // Simplified: just get latest record
    const row = await c.env.DB.prepare(
      `SELECT * FROM ${d.table} WHERE ${where} ORDER BY year DESC LIMIT 1`
    ).bind(...params).first();
    
    if (row) {
      summary[d.name] = row;
    } else {
      summary[d.name] = { record_count: 0, indicator_count: 0, year_range: null };
    }
  }

  return c.json(summary);
});

// --- Territory Coverage ---
app.get('/v2/territory/coverage', async (c) => {
  await validateKey(c);
  const year = c.req.query('year');

  const domains = [
    { name: 'education', table: 'education_summary' },
    { name: 'employment', table: 'employment_summary' },
    { name: 'labor', table: 'labor_summary' },
    { name: 'finance', table: 'finance_summary' },
    { name: 'weather', table: 'weather_summary' },
    { name: 'tourism', table: 'tourism_summary' },
  ];

  const results: Record<string, any> = {};

  for (const d of domains) {
    let q = `SELECT COUNT(DISTINCT municipality_code) as muni_count, COUNT(*) as record_count, MIN(year) as min_year, MAX(year) as max_year FROM ${d.table}`;
    const params: any[] = [];
    if (year) { q += ' WHERE year = ?'; params.push(parseInt(year)); }
    const row = await c.env.DB.prepare(q).bind(...params).first();
    results[d.name] = {
      municipality_count: row.muni_count,
      record_count: row.record_count,
      year_range: row.min_year ? [row.min_year, row.max_year] : null,
    };
  }

  return c.json(results);
});

// --- Territory List (Vale do Ribeira only) ---
app.get('/v2/territory/municipalities', async (c) => {
  await validateKey(c);
  const uf = c.req.query('uf');
  const limit = parseInt(c.req.query('limit') || '100');
  const offset = parseInt(c.req.query('offset') || '0');

  let q = 'SELECT code_ibge7, code_ibge6, name, uf, population, area_km2 FROM municipality_codes WHERE is_active = 1';
  const params: any[] = [];

  if (uf) { q += ' AND uf = ?'; params.push(uf.toUpperCase()); }

  q += ' ORDER BY name LIMIT ? OFFSET ?';
  params.push(limit, offset);

  const result = await c.env.DB.prepare(q).bind(...params).all();
  return c.json(result.results);
});

// --- Catalog Connectors ---
app.get('/v2/catalog/connectors', async (c) => {
  await validateKey(c);
  // Static list (could be cached in KV)
  return c.json([
    { connector_id: 'ibge_localidades', name: 'IBGE Localidades', source: 'IBGE', health_status: 'healthy' },
    { connector_id: 'ibge_geospatial', name: 'IBGE Geoespacial', source: 'IBGE', health_status: 'healthy' },
    { connector_id: 'turismo_tourism', name: 'Ministério do Turismo', source: 'MTur', health_status: 'healthy' },
    // ... others
  ]);
});

// --- Health ---
app.get('/health', (c) => c.json({ status: 'ok', timestamp: new Date().toISOString() }));

export default app;