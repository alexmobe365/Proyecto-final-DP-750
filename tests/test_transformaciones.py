"""Pruebas de las transformaciones (requieren Spark: se ejecutan desde 05_ejecutar_tests)."""

from decimal import Decimal

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402

from ventas.transformaciones import (calcular_importes, explotar_lineas, normalizar_clientes,  # noqa: E402
                                     normalizar_productos)

CTRL = ", _lote string, _fichero string, _fecha_ingesta timestamp"


def _clientes(spark, filas):
    return spark.createDataFrame(
        [f + ("carga_test", "f.csv", None) for f in filas],
        "cliente_id string, nombre string, email string, ciudad string, segmento string, fecha_alta string" + CTRL)


def test_normalizacion_de_clientes(spark):
    r = normalizar_clientes(_clientes(spark, [
        (" c0003 ", "  NEREA   MARTÍN ", "NEREA.MARTIN3@EXAMPLE.COM", " zaragoza ", "vip", "2025-04-12")])).first()
    assert (r.cliente_id, r.nombre, r.email, r.ciudad, r.segmento) == (
        "C0003", "Nerea Martín", "nerea.martin3@example.com", "Zaragoza", "VIP")
    assert str(r.fecha_alta) == "2025-04-12"


def test_mismo_cliente_con_formato_distinto_tiene_el_mismo_hash(spark):
    df = normalizar_clientes(_clientes(spark, [
        ("C0003", "Nerea Martín", "nerea.martin3@example.com", "Zaragoza", "Particular", "2025-04-12"),
        ("C0003", "  NEREA   MARTÍN ", "NEREA.MARTIN3@EXAMPLE.COM", " zaragoza ", "particular", "2025-04-12")]))
    assert df.select("hash_atributos").distinct().count() == 1


def test_fecha_imposible_se_convierte_en_null(spark):
    r = normalizar_clientes(_clientes(spark, [("C0001", "A B", "a@b.com", "Madrid", "Empresa", "2026-13-45")])).first()
    assert r.fecha_alta is None


def test_normalizacion_de_productos(spark):
    df = spark.createDataFrame(
        [("p005", "Cargador", "  electrónica", "24.99", "1", "c", "f", None),
         ("P009", "Set", "HOGAR ", "abc", "Sí", "c", "f", None),
         ("P021", "Libro", "libros", "18.50", "quizás", "c", "f", None)],
        "producto_id string, nombre string, categoria string, precio_lista string, activo string" + CTRL)
    filas = {r.producto_id: r for r in normalizar_productos(df).collect()}
    assert filas["P005"].categoria == "Electrónica" and filas["P005"].activo is True
    assert filas["P005"].precio_lista == Decimal("24.99")
    assert filas["P009"].precio_lista is None and filas["P009"].activo is True
    assert filas["P021"].activo is None


def test_explotar_lineas_e_importes(spark):
    pedidos = spark.createDataFrame(
        [("PED-000001", "c1", [("P001", "2", "10.50", "10"), ("P002", "dos", "5", None)])],
        "pedido_id string, _lote string, "
        "lineas array<struct<producto_id:string, cantidad:string, precio_unitario:string, descuento_pct:string>>")
    filas = calcular_importes(explotar_lineas(pedidos)).orderBy("num_linea").collect()
    assert [f.num_linea for f in filas] == [1, 2]
    l1, l2 = filas
    assert (l1.importe_bruto, l1.importe_descuento, l1.importe_neto) == (Decimal("21.00"), Decimal("2.10"), Decimal("18.90"))
    assert l2.cantidad is None and l2.importe_neto is None   # 'dos' no es convertible -> lo rechazará la regla
    assert l2.descuento_pct == Decimal("0.00")               # descuento ausente = 0
