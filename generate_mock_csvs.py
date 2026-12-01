#!/usr/bin/env python3
"""
Generate mock CSV data for 6 domains × 22 Vale do Ribeira municipalities
Run: python3 generate_mock_csvs.py
"""

import csv
import random
from datetime import date, timedelta

VALE_MUNICIPIOS = [
    {"code": "3502705", "name": "Apiaí", "pop_base": 25000, "area": 1050},
    {"code": "3505351", "name": "Barra do Chapéu", "pop_base": 6000, "area": 210},
    {"code": "3505401", "name": "Barra do Turvo", "pop_base": 7500, "area": 480},
    {"code": "3509254", "name": "Cajati", "pop_base": 28000, "area": 415},
    {"code": "3509908", "name": "Cananéia", "pop_base": 12000, "area": 1240},
    {"code": "3514809", "name": "Eldorado", "pop_base": 14000, "area": 1520},
    {"code": "3520301", "name": "Iguape", "pop_base": 28000, "area": 1970},
    {"code": "3520426", "name": "Ilha Comprida", "pop_base": 11000, "area": 185},
    {"code": "3521200", "name": "Iporanga", "pop_base": 4000, "area": 1150},
    {"code": "3522158", "name": "Itaóca", "pop_base": 2500, "area": 170},
    {"code": "3522653", "name": "Itapirapuã Paulista", "pop_base": 4500, "area": 190},
    {"code": "3523305", "name": "Itariri", "pop_base": 16000, "area": 620},
    {"code": "3524600", "name": "Jacupiranga", "pop_base": 17000, "area": 710},
    {"code": "3526100", "name": "Juquiá", "pop_base": 20000, "area": 420},
    {"code": "3526209", "name": "Juquitiba", "pop_base": 28000, "area": 520},
    {"code": "3529906", "name": "Miracatu", "pop_base": 28000, "area": 990},
    {"code": "3536208", "name": "Pariquera-Açu", "pop_base": 20000, "area": 360},
    {"code": "3537206", "name": "Pedro de Toledo", "pop_base": 10000, "area": 670},
    {"code": "3542602", "name": "Registro", "pop_base": 56000, "area": 720},
    {"code": "3542800", "name": "Ribeira", "pop_base": 18000, "area": 1410},
    {"code": "3549953", "name": "São Lourenço da Serra", "pop_base": 17000, "area": 185},
    {"code": "3551801", "name": "Sete Barras", "pop_base": 12000, "area": 1030},
]

def gen_education_csv():
    """INEP - Education: escolas, matrículas, IDEB, docentes"""
    with open('data/mock/vale_do_ribeira/education_inep.csv', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['municipality_code', 'year', 'indicator', 'value', 'unit', 'source_dataset'])
        for m in VALE_MUNICIPIOS:
            pop = m['pop_base']
            for year in [2021, 2022, 2023]:
                # Escolas
                n_escolas = max(1, int(pop / 800 * random.uniform(0.8, 1.2)))
                w.writerow([m['code'], year, 'escolas_total', n_escolas, 'unidades', 'inep_censo_escolar'])
                # Matrículas ensino fundamental
                mat_fund = int(pop * 0.15 * random.uniform(0.9, 1.1))
                w.writerow([m['code'], year, 'matriculas_ensino_fundamental', mat_fund, 'matrículas', 'inep_censo_escolar'])
                # Matrículas ensino médio
                mat_medio = int(pop * 0.05 * random.uniform(0.8, 1.2))
                w.writerow([m['code'], year, 'matriculas_ensino_medio', mat_medio, 'matrículas', 'inep_censo_escolar'])
                # Docentes
                docentes = int((mat_fund + mat_medio) / 25 * random.uniform(0.9, 1.1))
                w.writerow([m['code'], year, 'docentes_total', docentes, 'docentes', 'inep_censo_escolar'])
                # IDEB anos iniciais (bienal - só anos pares)
                if year % 2 == 0:
                    ideb_ai = round(random.uniform(4.0, 7.0), 1)
                    w.writerow([m['code'], year, 'ideb_anos_iniciais', ideb_ai, 'índice', 'inep_ideb'])
                    ideb_af = round(random.uniform(3.5, 6.5), 1)
                    w.writerow([m['code'], year, 'ideb_anos_finais', ideb_af, 'índice', 'inep_ideb'])
                # Taxa de distorção idade-série
                dist = round(random.uniform(10, 35), 1)
                w.writerow([m['code'], year, 'taxa_distorcao_idade_serie', dist, '%', 'inep_censo_escolar'])
                # Infraestrutura - escolas com internet
                esc_internet = int(n_escolas * random.uniform(0.6, 0.95))
                w.writerow([m['code'], year, 'escolas_com_internet', esc_internet, 'unidades', 'inep_censo_escolar'])
                # Infraestrutura - escolas com biblioteca
                esc_bib = int(n_escolas * random.uniform(0.4, 0.8))
                w.writerow([m['code'], year, 'escolas_com_biblioteca', esc_bib, 'unidades', 'inep_censo_escolar'])

def gen_employment_csv():
    """CAGED - Employment: admissões, demissões, saldo, setores"""
    with open('data/mock/vale_do_ribeira/employment_caged.csv', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['municipality_code', 'year', 'month', 'indicator', 'value', 'unit', 'source_dataset'])
        setores = ['agropecuaria', 'industria', 'construcao', 'comercio', 'servicos', 'administracao_publica']
        for m in VALE_MUNICIPIOS:
            pop = m['pop_base']
            base_formal = int(pop * 0.12 * random.uniform(0.8, 1.2))  # ~12% emprego formal
            for year in [2022, 2023]:
                for month in range(1, 13):
                    saz = 1.0 + 0.1 * random.uniform(-1, 1)
                    if month in [1, 2]: saz *= 1.1  # mais admissões início ano
                    if month == 12: saz *= 0.8  # menos em dezembro
                    
                    adm = int(base_formal * 0.03 * saz * random.uniform(0.8, 1.2))
                    dem = int(base_formal * 0.028 * saz * random.uniform(0.8, 1.2))
                    saldo = adm - dem
                    
                    w.writerow([m['code'], year, month, 'admissoes', adm, 'vínculos', 'caged'])
                    w.writerow([m['code'], year, month, 'desligamentos', dem, 'vínculos', 'caged'])
                    w.writerow([m['code'], year, month, 'saldo', saldo, 'vínculos', 'caged'])
                    w.writerow([m['code'], year, month, 'estoque_emprego_formal', base_formal + saldo, 'vínculos', 'caged'])
                    
                    # Por setor (apenas admissões)
                    for setor in setores:
                        pct = {'agropecuaria': 0.25, 'industria': 0.15, 'construcao': 0.08, 
                               'comercio': 0.20, 'servicos': 0.22, 'administracao_publica': 0.10}[setor]
                        w.writerow([m['code'], year, month, f'admissoes_{setor}', 
                                   int(adm * pct * random.uniform(0.8, 1.2)), 'vínculos', 'caged'])

def gen_labor_csv():
    """RAIS - Labor: vínculos, salários, horas, escolaridade"""
    with open('data/mock/vale_do_ribeira/labor_rais.csv', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['municipality_code', 'year', 'indicator', 'value', 'unit', 'source_dataset'])
        for m in VALE_MUNICIPIOS:
            pop = m['pop_base']
            for year in [2021, 2022]:
                vinculos = int(pop * 0.15 * random.uniform(0.9, 1.1))
                salario_medio = round(random.uniform(1800, 4500), 2)
                salario_mediano = round(salario_medio * random.uniform(0.7, 0.9), 2)
                
                w.writerow([m['code'], year, 'vinculos_ativos', vinculos, 'vínculos', 'rais'])
                w.writerow([m['code'], year, 'salario_medio', salario_medio, 'R$', 'rais'])
                w.writerow([m['code'], year, 'salario_mediano', salario_mediano, 'R$', 'rais'])
                w.writerow([m['code'], year, 'horas_contratuais_medias', round(random.uniform(40, 44), 1), 'horas/semana', 'rais'])
                
                # Por faixa salarial
                w.writerow([m['code'], year, 'ate_1_salario_minimo', int(vinculos * 0.15), 'vínculos', 'rais'])
                w.writerow([m['code'], year, 'de_1_a_2_salarios', int(vinculos * 0.30), 'vínculos', 'rais'])
                w.writerow([m['code'], year, 'de_2_a_3_salarios', int(vinculos * 0.25), 'vínculos', 'rais'])
                w.writerow([m['code'], year, 'acima_3_salarios', int(vinculos * 0.30), 'vínculos', 'rais'])
                
                # Escolaridade
                w.writerow([m['code'], year, 'ensino_fundamental_incompleto', int(vinculos * 0.20), 'vínculos', 'rais'])
                w.writerow([m['code'], year, 'ensino_fundamental_completo', int(vinculos * 0.15), 'vínculos', 'rais'])
                w.writerow([m['code'], year, 'ensino_medio_completo', int(vinculos * 0.35), 'vínculos', 'rais'])
                w.writerow([m['code'], year, 'ensino_superior_completo', int(vinculos * 0.30), 'vínculos', 'rais'])

def gen_finance_csv():
    """SICONFI - Finance: receitas, despesas, transferências"""
    with open('data/mock/vale_do_ribeira/finance_siconfi.csv', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['municipality_code', 'year', 'period', 'indicator', 'value', 'unit', 'source_dataset'])
        for m in VALE_MUNICIPIOS:
            pop = m['pop_base']
            # Receita per capita ~R$ 3000-8000
            rpc_base = random.uniform(3000, 8000)
            for year in [2021, 2022, 2023]:
                for period in ['1b', '2b', '3b', '4b', '5b', '6b']:  # bimestres
                    receita_total = pop * rpc_base * random.uniform(0.9, 1.1)
                    despesa_total = receita_total * random.uniform(0.85, 0.98)
                    
                    w.writerow([m['code'], year, period, 'receita_corrente_liquida', 
                               round(receita_total * random.uniform(0.7, 0.85), 2), 'R$', 'siconfi'])
                    w.writerow([m['code'], year, period, 'receita_tributaria_propria', 
                               round(receita_total * random.uniform(0.08, 0.18), 2), 'R$', 'siconfi'])
                    w.writerow([m['code'], year, period, 'transferencias_fpm', 
                               round(receita_total * random.uniform(0.35, 0.55), 2), 'R$', 'siconfi'])
                    w.writerow([m['code'], year, period, 'transferencias_estaduais', 
                               round(receita_total * random.uniform(0.15, 0.25), 2), 'R$', 'siconfi'])
                    w.writerow([m['code'], year, period, 'despesa_total_empenhada', 
                               round(despesa_total, 2), 'R$', 'siconfi'])
                    w.writerow([m['code'], year, period, 'despesa_pessoal', 
                               round(despesa_total * random.uniform(0.40, 0.54), 2), 'R$', 'siconfi'])
                    w.writerow([m['code'], year, period, 'despesa_saude', 
                               round(despesa_total * random.uniform(0.15, 0.22), 2), 'R$', 'siconfi'])
                    w.writerow([m['code'], year, period, 'despesa_educacao', 
                               round(despesa_total * random.uniform(0.25, 0.35), 2), 'R$', 'siconfi'])
                    w.writerow([m['code'], year, period, 'resultado_primario', 
                               round(receita_total - despesa_total, 2), 'R$', 'siconfi'])
                    w.writerow([m['code'], year, period, 'divida_consolidada', 
                               round(despesa_total * random.uniform(0.1, 0.8), 2), 'R$', 'siconfi'])

def gen_weather_csv():
    """INMET - Weather: temperatura, precipitação, umidade"""
    with open('data/mock/vale_do_ribeira/weather_inmet.csv', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['municipality_code', 'year', 'month', 'day', 'indicator', 'value', 'unit', 'source_dataset'])
        for m in VALE_MUNICIPIOS:
            # Vale do Ribeira: clima tropical úmido
            for year in [2022, 2023]:
                for month in range(1, 13):
                    days_in_month = [31,28,31,30,31,30,31,31,30,31,30,31][month-1]
                    if year == 2024 and month == 2: days_in_month = 29
                    
                    # Temperaturas sazonais
                    if month in [12,1,2]:  # verão
                        t_max_base, t_min_base = 32, 21
                        chuva_base = 200
                    elif month in [6,7,8]:  # inverno
                        t_max_base, t_min_base = 24, 13
                        chuva_base = 60
                    else:  # outono/primavera
                        t_max_base, t_min_base = 28, 17
                        chuva_base = 120
                    
                    for day in range(1, days_in_month + 1):
                        # Apenas dias alternados para não ficar gigante
                        if day % 3 != 0:
                            continue
                            
                        t_max = round(t_max_base + random.uniform(-3, 3), 1)
                        t_min = round(t_min_base + random.uniform(-3, 3), 1)
                        t_med = round((t_max + t_min) / 2 + random.uniform(-1, 1), 1)
                        chuva = round(random.uniform(0, chuva_base/10), 1)
                        if random.random() < 0.3:  # 30% dias sem chuva
                            chuva = 0
                        umid = round(random.uniform(65, 95), 1)
                        
                        w.writerow([m['code'], year, month, day, 'temp_max', t_max, '°C', 'inmet'])
                        w.writerow([m['code'], year, month, day, 'temp_min', t_min, '°C', 'inmet'])
                        w.writerow([m['code'], year, month, day, 'temp_media', t_med, '°C', 'inmet'])
                        w.writerow([m['code'], year, month, day, 'precipitacao', chuva, 'mm', 'inmet'])
                        w.writerow([m['code'], year, month, day, 'umidade_relativa', umid, '%', 'inmet'])

def gen_tourism_csv():
    """Turismo - visitantes, estabelecimentos, empregos"""
    with open('data/mock/vale_do_ribeira/tourism_turismo.csv', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['municipality_code', 'year', 'indicator', 'value', 'unit', 'source_dataset'])
        
        # Municípios turísticos do Vale (pesos maiores)
        pesos_turisticos = {
            '3509908': 3.0,  # Cananéia (ilha, patrimônio)
            '3520301': 2.5,  # Iguape (histórico)
            '3520426': 2.0,  # Ilha Comprida (praias)
            '3521200': 2.0,  # Iporanga (cavernas/PETAR)
            '3514809': 1.5,  # Eldorado (PETAR)
            '3542602': 1.5,  # Registro (comercial)
            '3542800': 1.5,  # Ribeira (PETAR)
        }
        
        for m in VALE_MUNICIPIOS:
            pop = m['pop_base']
            peso = pesos_turisticos.get(m['code'], 0.5)
            
            for year in [2021, 2022, 2023]:
                base_visitantes = int(pop * 2 * peso * random.uniform(0.8, 1.2))
                base_hospedagens = max(1, int(peso * random.uniform(3, 15)))
                
                w.writerow([m['code'], year, 'visitantes_anuais', base_visitantes, 'visitantes', 'mtur'])
                w.writerow([m['code'], year, 'estabelecimentos_hospedagem', base_hospedagens, 'unidades', 'mtur'])
                w.writerow([m['code'], year, 'leitos_hospedagem', base_hospedagens * random.randint(15, 40), 'leitos', 'mtur'])
                w.writerow([m['code'], year, 'taxa_ocupacao_media', round(random.uniform(35, 75), 1), '%', 'mtur'])
                w.writerow([m['code'], year, 'empregos_turismo_direto', int(base_hospedagens * random.uniform(8, 25)), 'empregos', 'mtur'])
                w.writerow([m['code'], year, 'renda_turismo', round(base_visitantes * random.uniform(80, 200), 2), 'R$', 'mtur'])
                
                # Tipos de atrativos
                w.writerow([m['code'], year, 'atrativos_naturais', random.randint(1, 8), 'unidades', 'mtur'])
                w.writerow([m['code'], year, 'atrativos_culturais', random.randint(1, 5), 'unidades', 'mtur'])
                w.writerow([m['code'], year, 'unidades_conservacao', 1 if m['code'] in ['3521200','3514809','3542800'] else 0, 'unidades', 'mtur'])

if __name__ == '__main__':
    print("Generating mock CSVs for 22 Vale do Ribeira municipalities...")
    gen_education_csv()
    print("  ✅ education_inep.csv")
    gen_employment_csv()
    print("  ✅ employment_caged.csv")
    gen_labor_csv()
    print("  ✅ labor_rais.csv")
    gen_finance_csv()
    print("  ✅ finance_siconfi.csv")
    gen_weather_csv()
    print("  ✅ weather_inmet.csv")
    gen_tourism_csv()
    print("  ✅ tourism_turismo.csv")
    print("\nAll files in data/mock/vale_do_ribeira/")
    
    # Count lines
    import os
    for fname in os.listdir('data/mock/vale_do_ribeira'):
        path = f'data/mock/vale_do_ribeira/{fname}'
        lines = sum(1 for _ in open(path))
        print(f"  {fname}: {lines-1} data rows")