import os

import pandas as pd
from plotnine import *
from dagster import AssetKey, asset, AssetIn
from plotnine import ggplot, aes, geom_point, labs, theme_minimal
from dagster import asset, asset_check, AssetCheckResult, MetadataValue
@asset
def raw_renta():
    """Carga los datos de distribución de renta"""
    df = pd.read_csv("datos/distribucion-renta-canarias.csv", sep=",", encoding="utf-8")
    df.drop(columns=["ESTADO_OBSERVACION#es", "CONFIDENCIALIDAD_OBSERVACION#es"], inplace=True)
    return df

@asset
def raw_codes():
    """Carga el catálogo de códigos de islas"""
    return pd.read_csv("datos/codislas.csv", sep=";", encoding="latin-1")

@asset
def raw_estudios():
    """Carga el nivel de estudios desde Excel"""
    return pd.read_excel('datos/nivelestudios.xlsx')
# ----------------------------------------------------------------------------------------------------
@asset_check(asset=raw_renta)
def check_raw_renta_no_nulls(raw_renta):
    null_counts = raw_renta.isnull().sum()
    nulls = null_counts[null_counts > 0]
    
    return AssetCheckResult(
        passed=len(nulls) == 0,
        metadata={"columnas_con_nulos": str(nulls.to_dict())}
    )

@asset_check(asset=raw_codes)
def check_raw_codes_no_nulls(raw_codes):
    null_counts = raw_codes.isnull().sum()
    nulls = null_counts[null_counts > 0]
    
    return AssetCheckResult(
        passed=len(nulls) == 0,
        metadata={"columnas_con_nulos": str(nulls.to_dict())}
    )

@asset_check(asset=raw_estudios)
def check_raw_estudios_no_nulls(raw_estudios):
    null_counts = raw_estudios.isnull().sum()
    nulls = null_counts[null_counts > 0]
    
    return AssetCheckResult(
        passed=len(nulls) == 0,
        metadata={"columnas_con_nulos": str(nulls.to_dict())}
    )
# ----------------------------------------------------------------------------------------------------

@asset
def cleaned_renta(raw_renta):
    """Limpia y filtra los datos de renta"""
    df = raw_renta.copy()

    
    df = df[
        (df['MEDIDAS_CODE'] == 'SUELDOS_SALARIOS') & 
        (df['TIME_PERIOD_CODE'] == 2023) & 
        (~df['TERRITORIO_CODE'].str.startswith('ES', na=False))
    ].copy()
    
    df.loc[df['TERRITORIO_CODE'] == '38013_2007', 'TERRITORIO_CODE'] = '38013'
    
    df.drop(columns=["TIME_PERIOD#es","TIME_PERIOD_CODE", "MEDIDAS#es", "MEDIDAS_CODE"], inplace=True)
    df.rename(columns={'TERRITORIO_CODE': 'Codigo', 'TERRITORIO#es': 'Municipio', 'OBS_VALUE': 'Renta'}, inplace=True)
    return df
# -----------------------------------------------------------------------------------------------------------
@asset_check(asset=cleaned_renta)
def check_codigos_postales(cleaned_renta):
    mascara = ~cleaned_renta['Codigo'].astype(str).str.match(r'^\d{5}$')
    codigos_invalidos = cleaned_renta.loc[mascara, 'Codigo'].tolist()

    return AssetCheckResult(
        passed=len(codigos_invalidos) == 0,
        metadata={"codigos_invalidos": str(codigos_invalidos)}
    )
# -----------------------------------------------------------------------------------------------------------
@asset
def cleaned_codes(raw_codes):
    """Procesa los códigos territoriales"""
    df = raw_codes.copy()
    df['Codigo'] = df['CPRO'].astype(str) + df['CMUN'].astype(str).str.zfill(3)
    df.drop(columns=["CPRO","CISLA", "CMUN", "DC", "NOMBRE"], inplace=True)
    return df
# ----------------------------------------------------------------------------------------------------------------
@asset_check(asset=cleaned_codes)
def check_codigos_cleaned_codes(cleaned_codes):
    """Verifica que todos los códigos tienen exactamente 5 dígitos"""
    mascara = ~cleaned_codes['Codigo'].astype(str).str.match(r'^\d{5}$')
    codigos_invalidos = cleaned_codes.loc[mascara, 'Codigo'].tolist()

    return AssetCheckResult(
        passed=len(codigos_invalidos) == 0,
        metadata={"codigos_invalidos": str(codigos_invalidos)}
    )
# ----------------------------------------------------------------------------------------------------------------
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
# -----------------------------------------------------------------------------------------------------------------
@asset_check(asset=cleaned_estudios)
def check_porcentaje_superior(cleaned_estudios):
    """Verifica que los porcentajes están entre 0 y 100"""
    mascara = ~cleaned_estudios['Porcentaje_Superior'].between(0, 100)
    valores_invalidos = cleaned_estudios.loc[mascara, ['Codigo', 'Porcentaje_Superior']].to_dict(orient='records')

    return AssetCheckResult(
        passed=len(valores_invalidos) == 0,
        metadata={"valores_fuera_de_rango": str(valores_invalidos)}
    )
# -----------------------------------------------------------------------------------------------------------------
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
# --------------------------------------------------------------------------------------------------------------------
@asset_check(asset=df_final)
def check_filas_df_final(df_final):
    """Verifica que el dataset final tiene exactamente 88 filas"""
    num_filas = len(df_final)
    
    return AssetCheckResult(
        passed=num_filas == 88,
        metadata={"filas_encontradas": num_filas, "filas_esperadas": 88}
    )
@asset_check(asset=df_final)
def check_nombres_islas(df_final):
    """Verifica que ningún nombre de isla tiene el formato 'Nombre, El/La'"""
    mascara = df_final['ISLA'].str.match(r'^.+,\s*(El|La)\s*$', na=False)
    islas_invalidas = df_final.loc[mascara, 'ISLA'].unique().tolist()

    return AssetCheckResult(
        passed=len(islas_invalidas) == 0,
        metadata={"islas_con_formato_invalido": str(islas_invalidas)}
    )

@asset_check(asset=df_final)
def check_numero_islas(df_final):
    """Verifica que el dataset contiene exactamente 7 islas"""
    islas = df_final['ISLA'].unique().tolist()
    
    return AssetCheckResult(
        passed=len(islas) == 7,
        metadata={"num_islas": len(islas), "islas_encontradas": str(islas)}
    )
# --------------------------------------------------------------------------------------------------------------------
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
    return df_gomera

# -----------------------------------------------------------------------------------------------------
@asset_check(asset=visualizaciones_generales)
def check_archivos_visualizaciones_generales(visualizaciones_generales):
    import os
    archivos = [
        "graficos_assets/1_grafico_renta_estudios.png",
        "graficos_assets/1_grafico_renta_estudios_facetado_recta.png"
    ]
    
    resultados = {f: os.path.getsize(f) if os.path.exists(f) else None for f in archivos}
    invalidos = {f: size for f, size in resultados.items() if size is None or size == 0}
    
    return AssetCheckResult(
        passed=len(invalidos) == 0,
        metadata={"archivos_invalidos": str(invalidos), "tamaños_kb": str({f: f"{s//1024}kb" for f, s in resultados.items() if s})}
    )

@asset_check(asset=visualizacion_gomera)
def check_etiquetas_largas_gomera(df_final):
    MAX_CARACTERES = 30
    df_gomera = df_final[df_final['ISLA'] == 'La Gomera'].copy()
    
    largas = df_gomera[df_gomera['Municipio'].str.len() > MAX_CARACTERES]['Municipio'].tolist()
    
    return AssetCheckResult(
        passed=len(largas) == 0,
        metadata={"etiquetas_largas": str(largas), "max_permitido": MAX_CARACTERES}
    )

@asset_check(asset=visualizacion_gomera)
def check_solapamiento_gomera(df_final):
    UMBRAL_X = 0.5  # diferencia mínima en % de estudios
    UMBRAL_Y = 2.0  # diferencia mínima en renta
    
    df_gomera = df_final[df_final['ISLA'] == 'La Gomera'].copy()
    
    solapados = []
    puntos = df_gomera[['Municipio', 'Porcentaje_Superior', 'Renta']].values
    
    for i in range(len(puntos)):
        for j in range(i + 1, len(puntos)):
            diff_x = abs(puntos[i][1] - puntos[j][1])
            diff_y = abs(puntos[i][2] - puntos[j][2])
            if diff_x < UMBRAL_X and diff_y < UMBRAL_Y:
                solapados.append({
                    "municipio_1": puntos[i][0],
                    "municipio_2": puntos[j][0],
                    "diff_x": round(diff_x, 2),
                    "diff_y": round(diff_y, 2)
                })
    
    return AssetCheckResult(
        passed=len(solapados) == 0,
        metadata={"pares_solapados": str(solapados)}
    )