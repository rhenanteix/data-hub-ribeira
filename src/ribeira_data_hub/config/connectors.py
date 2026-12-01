"""Configuração de conectores de dados externos.

Endpoints oficiais testados e validados (2026-12-01).
"""

CONNECTORS = {
    "ibge_localidades": {
        "name": "IBGE Localidades",
        "source": "IBGE",
        "base_url": "https://servicodados.ibge.gov.br/api/v1",
        "endpoints": {
            "municipios": "/localidades/municipios",
            "municipios_por_uf": "/localidades/estados/{uf}/municipios",
            "microrregioes": "/localidades/microrregioes",
            "mesorregioes": "/localidades/mesorregioes",
        },
        "auth": None,
        "rate_limit": "10 req/s",
        "status": "working",
        "notes": "Totalmente público, sem autenticação",
    },
    "ibge_sidra": {
        "name": "IBGE SIDRA (Indicadores)",
        "source": "IBGE",
        "base_url": "https://apisidra.ibge.gov.br/values",
        "endpoints": {
            "tabela": "/t/{tabela}/n{nivel}/{variaveis}/{classificacoes}/{periodo}",
        },
        "auth": None,
        "rate_limit": "5 req/s",
        "status": "working",
        "notes": "Indicadores socioeconômicos; ano 2026 não existe na maioria das tabelas",
    },
    "ibge_geospatial": {
        "name": "IBGE Geoespacial (Malhas)",
        "source": "IBGE",
        "base_url": "https://geo.ibge.gov.br",
        "endpoints": {
            "malha_municipios": "/dados/malhas/municipios/",
            "setores_censitarios": "/dados/malhas/setores/",
        },
        "auth": None,
        "rate_limit": "2 req/s",
        "status": "dns_fail",
        "notes": "geo.ibge.gov.br não resolve DNS público; usar geodata-br ou basedosdados",
    },
    "siconfi": {
        "name": "SICONFI - Finanças Públicas",
        "source": "Tesouro Nacional",
        "base_url": "https://apidatalake.tesouro.gov.br/ords/siconfi/tt",
        "endpoints": {
            "entes": "/entes",
            "entes_por_uf": "/entes?sigla_uf={uf}",
            "rreo": "/rreo?an_exercicio={ano}&id_ente={cod_ibge}&no_anexo={anexo}",
            "rgf": "/rgf?an_exercicio={ano}&id_ente={cod_ibge}&no_anexo={anexo}",
            "dca": "/dca?an_exercicio={ano}&id_ente={cod_ibge}",
            "msc_patrimonial": "/msc_patrimonial?an_exercicio={ano}&nr_mes={mes}&id_ente={cod_ibge}",
            "msc_orcamentaria": "/msc_orcamentaria?an_exercicio={ano}&nr_mes={mes}&id_ente={cod_ibge}",
            "anexos": "/anexos-relatorios",
            "extrato_entregas": "/extrato_entregas",
        },
        "auth": None,
        "rate_limit": "1 req/s (estrito)",
        "status": "working",
        "notes": "Oracle ORDS; paginação 5000 itens; usar offset/limit",
    },
    "inmet": {
        "name": "INMET - Dados Meteorológicos",
        "source": "INMET",
        "base_url": "https://apitempo.inmet.gov.br",
        "endpoints": {
            "estacoes_automaticas": "/estacoes/T",
            "estacoes_manuais": "/estacoes/M",
            "estacao_dados": "/token/estacao/{inicio}/{fim}/{codigo}/{token}",
            "estacao_dados_diario": "/token/estacao/diaria/{inicio}/{fim}/{codigo}/{token}",
            "todas_estacoes_dia": "/token/estacao/dados/{dia}/{token}",
        },
        "auth": "token_no_path",
        "token_env": "AGROBR_INMET_TOKEN",
        "rate_limit": "5 concurrent/UF",
        "status": "requires_token",
        "notes": "Token solicitado via e-mail cadastro.act@inmet.gov.br; históricos sem token via ZIPs em portal.inmet.gov.br/dadoshistoricos",
        "alternatives": {
            "zip_historicos": "https://portal.inmet.gov.br/dadoshistoricos (público, 2000+)",
            "agrobr": "Python lib agrobr (wraps API + ZIPs)",
            "basedosdados": "BigQuery público: basedosdados.br_inmet_bdmep",
        },
    },
    "inep": {
        "name": "INEP - Microdados Educacionais",
        "source": "INEP/MEC",
        "base_url": "https://download.inep.gov.br",
        "endpoints": {
            "microdados_censo_escolar": "/dados_abertos/microdados_censo_escolar_{ano}.zip",
            "microdados_educacao_superior": "/dados_abertos/microdados_educacao_superior_{ano}.zip",
            "microdados_enem": "/dados_abertos/microdados_enem_{ano}.zip",
            "sinopses_estatisticas": "/dados_abertos/sinopses_estatisticas/sinopse_estatistica_censo_escolar_{ano}.zip",
            "ideb_escolas": "https://api.dadosabertosinep.org/v1/ideb/escolas.json (não resolve DNS)",
        },
        "auth": None,
        "rate_limit": "N/A (download)",
        "status": "zip_only",
        "notes": "NÃO HÁ REST API PÚBLICA; apenas downloads ZIP anuais; processar CSVs internos após download",
        "alternatives": {
            "geodata_br": "geodata-br escolas (IBGE)",
            "basedosdados": "BigQuery: basedosdados.br_inep_censo_escolar",
            "ideb_api": "api.dadosabertosinep.org (instável/privado)",
        },
    },
    "caged": {
        "name": "CAGED - Emprego Formal",
        "source": "Ministério do Trabalho",
        "base_url": "https://www.gov.br/trabalho",
        "endpoints": {},
        "auth": "unknown",
        "rate_limit": "unknown",
        "status": "unknown",
        "notes": "Endpoint REST não documentado publicamente; microdados via FTP ou basedosdados",
        "alternatives": {
            "basedosdados": "BigQuery: basedosdados.br_me_caged",
            "ftp": "ftp.mte.gov.br (requer credenciais)",
            "sidra": "IBGE SIDRA tabelas de emprego",
        },
    },
    "rais": {
        "name": "RAIS - Relação Anual de Informações Sociais",
        "source": "Ministério do Trabalho",
        "base_url": "https://www.gov.br/trabalho",
        "endpoints": {},
        "auth": "unknown",
        "rate_limit": "unknown",
        "status": "unknown",
        "notes": "Similar ao CAGED; microdados anuais",
        "alternatives": {
            "basedosdados": "BigQuery: basedosdados.br_me_rais",
        },
    },
    "turismo": {
        "name": "Ministério do Turismo - Dados Abertos",
        "source": "MTur",
        "base_url": "https://dados.gov.br",
        "endpoints": {
            "ckan_package": "/api/3/action/package_show?id={dataset_id}",
            "resource_download": "/dataset/{dataset}/resource/{resource_id}",
        },
        "auth": None,
        "rate_limit": "CKAN default",
        "status": "working",
        "notes": "Via portal dados.gov.br CKAN; datasets: estabelecimentos-hospedagem, fluxo-turistas",
    },
}

# Domínios mapeados para conectores primários
DOMAIN_CONNECTORS = {
    "education": ["inep", "ibge_sidra", "geodata_br"],
    "employment": ["caged", "rais", "ibge_sidra", "basedosdados"],
    "labor": ["rais", "caged", "ibge_sidra"],
    "finance": ["siconfi"],
    "weather": ["inmet", "basedosdados"],
    "tourism": ["turismo"],
}

# Configurações de fallback por domínio
FALLBACK_STRATEGY = {
    "education": ["mock", "ibge_sidra", "geodata_br"],
    "employment": ["mock", "basedosdados", "ibge_sidra"],
    "labor": ["mock", "basedosdados", "ibge_sidra"],
    "finance": ["siconfi", "mock"],
    "weather": ["mock", "inmet_zip", "basedosdados"],
    "tourism": ["turismo", "mock"],
}