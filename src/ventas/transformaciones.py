"""Transformaciones de bronze a silver: normalización, tipado, explosión de líneas e importes.

Criterio general: bronze guarda los valores tal y como llegan (texto). Aquí se limpian y se
convierten con try_cast, que devuelve NULL en lugar de fallar si el valor no es convertible.
El registro original se conserva en la columna _raw para poder guardarlo en la tabla de rechazos.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

COLS_CLIENTES = ["cliente_id", "nombre", "email", "ciudad", "segmento", "fecha_alta"]
COLS_PRODUCTOS = ["producto_id", "nombre", "categoria", "precio_lista", "activo"]
COLS_PEDIDOS = ["pedido_id", "cliente_id", "fecha_pedido", "canal", "estado", "lineas", "_corrupt_record"]
COLS_LINEA = ["producto_id", "cantidad", "precio_unitario", "descuento_pct"]
COLS_CONTROL = ["_lote", "_fichero", "_fecha_ingesta"]


def limpiar_texto(c) -> Column:
    """Quita espacios al principio y al final y colapsa espacios repetidos."""
    c = F.col(c) if isinstance(c, str) else c
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def try_cast(expr_sql: str, tipo: str) -> Column:
    """Conversión segura: NULL si el valor no es convertible (compatible con modo ANSI)."""
    return F.expr(f"try_cast(trim({expr_sql}) AS {tipo})")


def hash_atributos(*cols: str) -> Column:
    """Huella SHA-256 de los atributos de negocio: permite detectar cambios en los MERGE."""
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<nulo>")) for c in cols]), 256)


def normalizar_clientes(df: DataFrame) -> DataFrame:
    segmento = F.lower(F.trim("segmento"))
    return (df.select(
        F.struct(*COLS_CLIENTES).alias("_raw"),
        F.upper(F.trim("cliente_id")).alias("cliente_id"),
        F.initcap(limpiar_texto("nombre")).alias("nombre"),
        F.lower(F.trim("email")).alias("email"),
        F.initcap(limpiar_texto("ciudad")).alias("ciudad"),
        F.when(segmento == "particular", "Particular")
         .when(segmento == "empresa", "Empresa")
         .when(segmento == "vip", "VIP")
         .otherwise(F.trim("segmento")).alias("segmento"),
        try_cast("fecha_alta", "DATE").alias("fecha_alta"),
        *COLS_CONTROL)
        .withColumn("hash_atributos", hash_atributos("nombre", "email", "ciudad", "segmento", "fecha_alta")))


def normalizar_productos(df: DataFrame) -> DataFrame:
    activo = F.lower(F.trim("activo"))
    return (df.select(
        F.struct(*COLS_PRODUCTOS).alias("_raw"),
        F.upper(F.trim("producto_id")).alias("producto_id"),
        limpiar_texto("nombre").alias("nombre"),
        F.initcap(limpiar_texto("categoria")).alias("categoria"),
        try_cast("precio_lista", "DECIMAL(10,2)").alias("precio_lista"),
        F.when(activo.isin("true", "1", "si", "sí", "s"), F.lit(True))
         .when(activo.isin("false", "0", "no", "n"), F.lit(False)).alias("activo"),
        *COLS_CONTROL)
        .withColumn("hash_atributos", hash_atributos("nombre", "categoria", "precio_lista", "activo")))


def normalizar_pedidos(df: DataFrame) -> DataFrame:
    return (df.select(
        F.struct(*COLS_PEDIDOS).alias("_raw"),
        F.upper(F.trim("pedido_id")).alias("pedido_id"),
        F.upper(F.trim("cliente_id")).alias("cliente_id"),
        try_cast("fecha_pedido", "DATE").alias("fecha_pedido"),
        F.lower(F.trim("canal")).alias("canal"),
        F.lower(F.trim("estado")).alias("estado"),
        "lineas",
        "_corrupt_record",
        *COLS_CONTROL)
        .withColumn("hash_atributos", hash_atributos("cliente_id", "fecha_pedido", "canal", "estado")))


def explotar_lineas(pedidos: DataFrame) -> DataFrame:
    """Pasa de un pedido con un array de líneas a una fila por línea (num_linea empieza en 1)."""
    exp = pedidos.select("pedido_id", "_lote", F.posexplode("lineas").alias("pos", "linea"))
    return (exp.select(
        F.struct("pedido_id", (F.col("pos") + 1).alias("num_linea"),
                 *[F.col(f"linea.{c}").alias(c) for c in COLS_LINEA]).alias("_raw"),
        "pedido_id",
        (F.col("pos") + 1).alias("num_linea"),
        F.upper(F.trim("linea.producto_id")).alias("producto_id"),
        try_cast("linea.cantidad", "INT").alias("cantidad"),
        try_cast("linea.precio_unitario", "DECIMAL(10,2)").alias("precio_unitario"),
        F.when(F.col("linea.descuento_pct").isNull(), F.lit(0).cast("DECIMAL(5,2)"))
         .otherwise(try_cast("linea.descuento_pct", "DECIMAL(5,2)")).alias("descuento_pct"),
        "_lote")
        .withColumn("hash_atributos", hash_atributos("producto_id", "cantidad", "precio_unitario", "descuento_pct")))


def calcular_importes(lineas: DataFrame) -> DataFrame:
    """Columnas derivadas: importe bruto, importe de descuento e importe neto de cada línea."""
    bruto = F.round(F.col("cantidad") * F.col("precio_unitario"), 2).cast("DECIMAL(12,2)")
    return (lineas
            .withColumn("importe_bruto", bruto)
            .withColumn("importe_descuento",
                        F.round(F.col("importe_bruto") * F.col("descuento_pct") / 100, 2).cast("DECIMAL(12,2)"))
            .withColumn("importe_neto", (F.col("importe_bruto") - F.col("importe_descuento")).cast("DECIMAL(12,2)")))


def marcar_existencia(df: DataFrame, referencia: DataFrame, clave: str, columna_flag: str) -> DataFrame:
    """Añade un booleano que indica si la clave existe en la tabla de referencia (integridad referencial)."""
    ref = referencia.select(clave).distinct().withColumn(columna_flag, F.lit(True))
    return (df.join(ref, on=clave, how="left")
              .withColumn(columna_flag, F.coalesce(F.col(columna_flag), F.lit(False))))
