# Vale do Ribeira - 23 Municípios Foco
# Código IBGE 7 dígitos | Nome | UF

VALE_DO_RIBEIRA_MUNICIPIOS = [
    {"code_ibge7": "3502705", "name": "Apiaí", "uf": "SP"},
    {"code_ibge7": "3505351", "name": "Barra do Chapéu", "uf": "SP"},
    {"code_ibge7": "3505401", "name": "Barra do Turvo", "uf": "SP"},
    {"code_ibge7": "3509254", "name": "Cajati", "uf": "SP"},
    {"code_ibge7": "3509908", "name": "Cananéia", "uf": "SP"},
    {"code_ibge7": "3514809", "name": "Eldorado", "uf": "SP"},
    {"code_ibge7": "3520301", "name": "Iguape", "uf": "SP"},
    {"code_ibge7": "3520426", "name": "Ilha Comprida", "uf": "SP"},
    {"code_ibge7": "3521200", "name": "Iporanga", "uf": "SP"},
    {"code_ibge7": "3522158", "name": "Itaóca", "uf": "SP"},
    {"code_ibge7": "3522653", "name": "Itapirapuã Paulista", "uf": "SP"},
    {"code_ibge7": "3523305", "name": "Itariri", "uf": "SP"},
    {"code_ibge7": "3524600", "name": "Jacupiranga", "uf": "SP"},
    {"code_ibge7": "3526100", "name": "Juquiá", "uf": "SP"},
    {"code_ibge7": "3526209", "name": "Juquitiba", "uf": "SP"},
    {"code_ibge7": "3529906", "name": "Miracatu", "uf": "SP"},
    {"code_ibge7": "3536208", "name": "Pariquera-Açu", "uf": "SP"},
    {"code_ibge7": "3537206", "name": "Pedro de Toledo", "uf": "SP"},
    {"code_ibge7": "3542602", "name": "Registro", "uf": "SP"},
    {"code_ibge7": "3542800", "name": "Ribeira", "uf": "SP"},
    {"code_ibge7": "3549953", "name": "São Lourenço da Serra", "uf": "SP"},
    {"code_ibge7": "3551801", "name": "Sete Barras", "uf": "SP"},
]

# Apenas códigos para uso rápido
VALE_DO_RIBEIRA_CODES = [m["code_ibge7"] for m in VALE_DO_RIBEIRA_MUNICIPIOS]
VALE_DO_RIBEIRA_CODES_6 = [m["code_ibge7"][:6] for m in VALE_DO_RIBEIRA_MUNICIPIOS]
VALE_DO_RIBEIRA_NAMES = [m["name"] for m in VALE_DO_RIBEIRA_MUNICIPIOS]

# Comma-separated para CLI
VALE_DO_RIBEIRA_CODES_CSV = ",".join(VALE_DO_RIBEIRA_CODES)