import pandas as pd
from plotnine import *

df_renta = pd.read_csv("datos/distribucion-renta-canarias.csv", sep=",", encoding="utf-8")

df_renta.drop(columns=["ESTADO_OBSERVACION#es","CONFIDENCIALIDAD_OBSERVACION#es"], inplace=True)

df = df_renta[
    (df_renta['MEDIDAS_CODE'] == 'SUELDOS_SALARIOS') & 
    (df_renta['TIME_PERIOD_CODE'] == 2023) & 
    (~df_renta['TERRITORIO_CODE'].str.startswith('ES', na=False))
]

df.drop(columns=["TIME_PERIOD#es","TIME_PERIOD_CODE", "MEDIDAS#es", "MEDIDAS_CODE"], inplace=True)
df.rename(columns={'TERRITORIO_CODE': 'Codigo', 'TERRITORIO#es': 'Municipio', 'OBS_VALUE': 'Renta'}, inplace=True) 
df.loc[df['Codigo'] == '38013_2007', 'Codigo'] = '38013'
print("\n=== Primeras filas ===")
print(df.head(10))
print("=== Forma del DataFrame ===")
print(df.shape)

df_codes = pd.read_csv("datos/codislas.csv", sep=";", encoding="latin-1")


df_codes['Codigo'] = (
    df_codes['CPRO'].astype(str) + 
    df_codes['CMUN'].astype(str).str.zfill(3)
)
df_codes.drop(columns=["CPRO","CISLA", "CMUN", "DC", "NOMBRE"], inplace=True)

print("\n=== Primeras filas ===")
print(df_codes.head(10))
print("=== Forma del DataFrame ===")
print(df_codes.shape)


df_estudios = pd.read_excel('datos/nivelestudios.xlsx')

df_brecha = df_estudios[
    (df_estudios['Nivel de estudios en curso'].isin(['Educación superior', 'Total'])) & 
    (df_estudios['Periodo'] == '2023-01-01') & 
    (df_estudios['Sexo'] == 'Total')
]

import pandas as pd

df_agrupado = df_brecha.groupby(['Municipios de 500 habitantes o más', 'Nivel de estudios en curso'])['Total'].sum().unstack(fill_value=0).reset_index()
df_agrupado['Porcentaje_Superior'] = (df_agrupado['Educación superior'] / df_agrupado['Total'] * 100).round(2)

df_agrupado[['Codigo', 'Municipio']] = df_agrupado['Municipios de 500 habitantes o más'].str.split(' ', n=1, expand=True)

df_agrupado = df_agrupado.drop(columns=['Municipios de 500 habitantes o más'])

df_agrupado.drop(columns=["Educación superior","Total", "Municipio"], inplace=True)

print(df_agrupado.columns.tolist())
print("\n=========================================================================")
print(df_agrupado.head(10))
print("=== Forma del DataFrame ===")
print(df_agrupado.shape)

df_final = df.merge(df_codes, on='Codigo').merge(df_agrupado, on='Codigo')

print(df_final.columns.tolist())
print("\n=========================================================================")
print(df_final.head(10))
print("=== Forma del DataFrame ===")
print(df_final.shape)

diferencia = df[~df['Codigo'].isin(df_final['Codigo'])]
print(diferencia)

df_final = df.merge(df_codes, on='Codigo').merge(df_agrupado, on='Codigo')

import pandas as pd

cambios = {
    'Hierro, El ': 'El Hierro',
    'Palma, La ': 'La Palma',
    'Gomera, La ': 'La Gomera'
}

df_final['ISLA'] = df_final['ISLA'].replace(cambios)

print(df_final.columns.tolist())
print("\n=========================================================================")
print(df_final.head(10))


print("=== Forma del DataFrame ===")
print(df_final.shape)

from plotnine import ggplot, aes, geom_point, labs, theme_minimal

grafico = (
    ggplot(df_final) 
    + aes(
        x='Porcentaje_Superior', 
        y='Renta', 
        color='ISLA'
    )
    + geom_point(size=3, alpha=0.7)
    + labs(
        title='Relación entre Sueldos/Salarios y Estudios Superiores',
        subtitle='Desglose por islas',
        x='Porcentaje de Estudios Superiores (%)',
        y='Porcentaje de Sueldos y Salarios (%)',
        color='Isla'
    )
    + scale_x_continuous(
        breaks=range(int(df_final['Porcentaje_Superior'].min()), 
                     int(df_final['Porcentaje_Superior'].max()) + 2)
    )
    + theme_minimal()
)

grafico.save("graficos_LAB/grafico_renta_estudios.png")

from plotnine import facet_wrap

(
    ggplot(df_final)
    + aes(x='Porcentaje_Superior', y='Renta', color='ISLA')
    + geom_point()
    + facet_wrap('~ISLA')
    + theme_minimal()
)

grafico_facetado = grafico + facet_wrap('~ISLA')

grafico_facetado.save("graficos_LAB/grafico_renta_estudios_2.png")

from plotnine import ggplot, aes, geom_point, geom_text, theme_minimal, labs

df_gomera = df_final[df_final['ISLA'] == 'La Gomera'].copy()

y_min = df_gomera['Renta'].min() - 1
y_max = df_gomera['Renta'].max() + 5

x_min = df_gomera['Porcentaje_Superior'].min() - 1
x_max = df_gomera['Porcentaje_Superior'].max() + 1

p_gomera = (
    ggplot(df_gomera)
    + aes(x='Porcentaje_Superior', y='Renta', label='Municipio') 
    + geom_point(color='darkgreen', size=3) 
    + geom_text(
        va='bottom',
        ha='right',
        size=8,
        nudge_y=0.2,
        angle=-15
    )
    + labs(
        title='La Gomera: Sueldos/Salarios y Estudios Superiores',
        x='Porcentaje de Estudios Superiores (%)',
        y='Porcentaje de Sueldos y Salarios (%)',
        caption='Fuente: Datos de brecha salarios/estudios'
    )
    + scale_x_continuous(
        breaks=range(int(df_gomera['Porcentaje_Superior'].min()), 
                     int(df_gomera['Porcentaje_Superior'].max()) + 2)
    )
    + theme_minimal()
    + expand_limits(y=df_gomera['Renta'].max() + 5, x=df_gomera['Porcentaje_Superior'].max() + 1)
    
)

p_gomera = (
    p_gomera 
    + expand_limits(y=(y_min, y_max), x=(x_min, x_max))
)

p_gomera.save("graficos_LAB/grafico_gomera.png")

grafico_facetado_con_recta = (
    grafico 
    + facet_wrap('~ISLA') 
    + geom_smooth(method='lm', color='blue', se=True)
)

grafico_facetado_con_recta.save("graficos_LAB/grafico_renta_estudios_facetado_recta.png")