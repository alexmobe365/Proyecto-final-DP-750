"""Funciones de calidad de datos: reglas, duplicados, rechazos y métricas."""

from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

COL_REGLAS = "_reglas_incumplidas"
REGLA_DUPLICADO = "duplicado_en_lote"

ESQUEMA_RECHAZOS = T.StructType([
    T.StructField("lote", T.StringType()),
    T.StructField("tabla", T.StringType()),
    T.StructField("clave", T.StringType()),
    T.StructField("reglas_incumplidas", T.ArrayType(T.StringType())),
    T.StructField("registro", T.StringType()),
    T.StructField("fecha_rechazo", T.TimestampType()),
])

ESQUEMA_METRICAS = T.StructType([
    T.StructField("lote", T.StringType()),
    T.StructField("tabla", T.StringType()),
    T.StructField("leidos", T.LongType()),
    T.StructField("duplicados", T.LongType()),
    T.StructField("rechazados", T.LongType()),
    T.StructField("validos", T.LongType()),
    T.StructField("insertados", T.LongType()),
    T.StructField("actualizados", T.LongType()),
    T.StructField("version_antes", T.LongType()),
    T.StructField("version_despues", T.LongType()),
    T.StructField("fecha_proceso", T.TimestampType()),
])


def aplicar_reglas(df: DataFrame, reglas: dict) -> DataFrame:
    """Añade la columna _reglas_incumplidas (array con el nombre de cada regla que falla).

    Una regla falla si su expresión es FALSE o NULL: un NULL nunca se da por bueno.
    """
    fallos = [F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(nombre))
              for nombre, expr in reglas.items()]
    return df.withColumn(COL_REGLAS, F.filter(F.array(*fallos), lambda x: x.isNotNull()))


def separar_validos(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Divide un DataFrame con _reglas_incumplidas en (válidos, rechazados)."""
    validos = df.filter(F.size(COL_REGLAS) == 0).drop(COL_REGLAS)
    rechazados = df.filter(F.size(COL_REGLAS) > 0)
    return validos, rechazados


def separar_duplicados(df: DataFrame, claves: list[str], orden: list) -> tuple[DataFrame, DataFrame]:
    """Deduplica por clave de negocio dentro del lote. Devuelve (únicos, duplicados).

    Se conserva la primera fila según `orden`. Las filas con alguna clave nula NO se tratan
    como duplicadas entre sí: pasan como únicas y las rechaza después la regla de la clave.
    """
    w = Window.partitionBy(*claves).orderBy(*orden)
    clave_nula = reduce(lambda a, b: a | b, [F.col(c).isNull() for c in claves])
    con_rn = df.withColumn("_rn", F.when(clave_nula, F.lit(1)).otherwise(F.row_number().over(w)))
    unicos = con_rn.filter(F.col("_rn") == 1).drop("_rn")
    duplicados = con_rn.filter(F.col("_rn") > 1).drop("_rn").withColumn(
        COL_REGLAS, F.array(F.lit(REGLA_DUPLICADO)))
    return unicos, duplicados


def construir_rechazos(df: DataFrame, lote: str, tabla: str, claves: list[str]) -> DataFrame:
    """Da formato de tabla de rechazos: clave legible + reglas incumplidas + registro original (JSON)."""
    return df.select(
        F.lit(lote).alias("lote"),
        F.lit(tabla).alias("tabla"),
        F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("<nulo>")) for c in claves]).alias("clave"),
        F.col(COL_REGLAS).alias("reglas_incumplidas"),
        F.to_json(F.col("_raw")).alias("registro"),
        F.current_timestamp().alias("fecha_rechazo"),
    )


def registrar_rechazos(spark, df_rechazos: DataFrame, tabla_destino: str, lote: str, tabla: str) -> None:
    """Sustituye los rechazos de (lote, tabla): reejecutar un lote no duplica los rechazos."""
    spark.sql(f"DELETE FROM {tabla_destino} WHERE lote = '{lote}' AND tabla = '{tabla}'")
    df_rechazos.select([f.name for f in ESQUEMA_RECHAZOS]).write.mode("append").saveAsTable(tabla_destino)


def registrar_metricas(spark, tabla_destino: str, metricas: dict) -> None:
    """Añade una fila de métricas (histórico de ejecuciones: se guarda cada ejecución)."""
    from datetime import datetime
    fila = {**metricas, "fecha_proceso": datetime.now()}
    valores = [fila.get(f.name) for f in ESQUEMA_METRICAS]
    spark.createDataFrame([valores], ESQUEMA_METRICAS).write.mode("append").saveAsTable(tabla_destino)
