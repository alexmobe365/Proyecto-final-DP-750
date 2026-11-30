"""Pruebas de las funciones de calidad (requieren Spark: se ejecutan desde 05_ejecutar_tests)."""

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402

from ventas.calidad import (COL_REGLAS, REGLA_DUPLICADO, aplicar_reglas, construir_rechazos,  # noqa: E402
                            separar_duplicados, separar_validos)
from ventas.reglas import REGLAS_LINEAS  # noqa: E402


def test_regla_que_da_null_cuenta_como_fallo(spark):
    df = spark.createDataFrame([(1, 5), (2, None), (3, -1)], "id int, cantidad int")
    res = {r.id: r[COL_REGLAS] for r in aplicar_reglas(df, {"cantidad_positiva": "cantidad > 0"}).collect()}
    assert res == {1: [], 2: ["cantidad_positiva"], 3: ["cantidad_positiva"]}


def test_un_registro_puede_incumplir_varias_reglas(spark):
    df = spark.createDataFrame([(True, 0, 10.0, 150.0)],
                               "_producto_existe boolean, cantidad int, precio_unitario double, descuento_pct double")
    fallos = aplicar_reglas(df, REGLAS_LINEAS).first()[COL_REGLAS]
    assert sorted(fallos) == ["cantidad_positiva", "descuento_en_rango"]


def test_separar_validos_no_pierde_filas(spark):
    df = spark.createDataFrame([(i,) for i in range(-3, 7)], "cantidad int")
    validos, rechazados = separar_validos(aplicar_reglas(df, {"positiva": "cantidad > 0"}))
    assert validos.count() == 6 and rechazados.count() == 4
    assert COL_REGLAS not in validos.columns


def test_separar_duplicados_por_clave(spark):
    df = spark.createDataFrame([("C1", 1), ("C1", 2), ("C2", 3), (None, 4), (None, 5)], "id string, orden int")
    unicos, duplicados = separar_duplicados(df, ["id"], [F.col("orden").desc()])
    # Se queda la fila con mayor 'orden' de C1; las claves nulas no se tratan como duplicadas
    assert sorted(r.orden for r in unicos.collect()) == [2, 3, 4, 5]
    dup = duplicados.collect()
    assert [(r.id, r.orden) for r in dup] == [("C1", 1)]
    assert dup[0][COL_REGLAS] == [REGLA_DUPLICADO]


def test_construir_rechazos_guarda_registro_original(spark):
    df = (spark.createDataFrame([("PED-1", 3, "texto original")], "pedido_id string, num_linea int, valor string")
          .withColumn("_raw", F.struct("pedido_id", "valor"))
          .withColumn(COL_REGLAS, F.array(F.lit("regla_x"))))
    r = construir_rechazos(df, "carga_99", "lineas_pedido", ["pedido_id", "num_linea"]).first()
    assert (r.lote, r.tabla, r.clave) == ("carga_99", "lineas_pedido", "PED-1|3")
    assert r.reglas_incumplidas == ["regla_x"]
    assert "texto original" in r.registro
