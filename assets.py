import pandas as pd
from plotnine import *
from dagster import asset, AssetIn
from plotnine import ggplot, aes, geom_point, labs, theme_minimal
@asset
def raw_renta():
    """Carga los datos de distribución de renta"""
    return pd.read_csv("datos/distribucion-renta-canarias.csv", sep=",", encoding="utf-8")

@asset
def raw_codes():
    """Carga el catálogo de códigos de islas"""
    return pd.read_csv("datos/codislas.csv", sep=";", encoding="latin-1")

@asset
def raw_estudios():
    """Carga el nivel de estudios desde Excel"""
    return pd.read_excel('datos/nivelestudios.xlsx')

@asset
def cleaned_renta(raw_renta):
    """Limpia y filtra los datos de renta"""
    df = raw_renta.copy()
    df.drop(columns=["ESTADO_OBSERVACION#es","CONFIDENCIALIDAD_OBSERVACION#es"], inplace=True)
    
    df = df[
        (df['MEDIDAS_CODE'] == 'SUELDOS_SALARIOS') & 
        (df['TIME_PERIOD_CODE'] == 2023) & 
        (~df['TERRITORIO_CODE'].str.startswith('ES', na=False))
    ].copy()
    
    df.loc[df['TERRITORIO_CODE'] == '38013_2007', 'TERRITORIO_CODE'] = '38013'
    
    df.drop(columns=["TIME_PERIOD#es","TIME_PERIOD_CODE", "MEDIDAS#es", "MEDIDAS_CODE"], inplace=True)
    df.rename(columns={'TERRITORIO_CODE': 'Codigo', 'TERRITORIO#es': 'Municipio', 'OBS_VALUE': 'Renta'}, inplace=True)
    return df

@asset
def cleaned_codes(raw_codes):
    """Procesa los códigos territoriales"""
    df = raw_codes.copy()
    df['Codigo'] = df['CPRO'].astype(str) + df['CMUN'].astype(str).str.zfill(3)
    df.drop(columns=["CPRO","CISLA", "CMUN", "DC", "NOMBRE"], inplace=True)
    return df

@asset
def cleaned_estudios(raw_estudios):
    """Calcula el porcentaje de estudios superiores por municipio"""
    df_brecha = raw_estudios[
        (raw_estudios['Nivel de estudios en curso'].isin(['Educación superior', 'Total'])) & 
        (raw_estudios['Periodo'] == '2023-01-01') & 
        (raw_estudios['Sexo'] == 'Total')
    ].copy()

    df_agrupado = df_brecha.groupby(['Municipios de 500 habitantes o más', 'Nivel de estudios en curso'])['Total'].sum().unstack(fill_value=0).reset_index()
    df_agrupado['Porcentaje_Superior'] = (df_agrupado['Educación superior'] / df_agrupado['Total'] * 100).round(2)
    
    df_agrupado[['Codigo', 'Municipio']] = df_agrupado['Municipios de 500 habitantes o más'].str.split(' ', n=1, expand=True)
    return df_agrupado[['Codigo', 'Porcentaje_Superior']]

@asset
def df_final(cleaned_renta, cleaned_codes, cleaned_estudios):
    """Une todos los datasets y normaliza nombres de islas"""
    df = cleaned_renta.merge(cleaned_codes, on='Codigo').merge(cleaned_estudios, on='Codigo')
    
    cambios = {
        'Hierro, El ': 'El Hierro',
        'Palma, La ': 'La Palma',
        'Gomera, La ': 'La Gomera'
    }
    df['ISLA'] = df['ISLA'].replace(cambios)
    return df


@asset
def visualizaciones_generales(df_final):
    """Genera y guarda los gráficos generales y facetados"""
    grafico = (
        ggplot(df_final) 
        + aes(x='Porcentaje_Superior', y='Renta', color='ISLA')
        + geom_point(size=3, alpha=0.7)
        + labs(title='Relación entre Sueldos/Salarios y Estudios Superiores',
        subtitle='Desglose por islas',
        x='Porcentaje de Estudios Superiores (%)',
        y='Porcentaje de Sueldos y Salarios (%)',
        color='Isla')
        + theme_minimal()
        + scale_x_continuous(
        breaks=range(int(df_final['Porcentaje_Superior'].min()), 
                     int(df_final['Porcentaje_Superior'].max()) + 2))
    )
    grafico.save("graficos_assets/1_grafico_renta_estudios.png")
    
    grafico_facetado = (
        grafico 
        + facet_wrap('~ISLA') 
        + geom_smooth(method='lm', color='blue', se=True)
    )
    grafico_facetado.save("graficos_assets/1_grafico_renta_estudios_facetado_recta.png")
    return True

@asset
def visualizacion_gomera(df_final):
    """Genera el gráfico específico de La Gomera"""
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
        + expand_limits(y=df_gomera['Renta'].max() + 5, x=df_gomera['Porcentaje_Superior'].max() + 1))

    p_gomera = (
        p_gomera 
        + expand_limits(y=(y_min, y_max), x=(x_min, x_max)))

    p_gomera.save("graficos_assets/1_grafico_gomera.png")
    return True