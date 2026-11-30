"""Pruebas de los datos de ejemplo (no necesitan Spark: se pueden ejecutar en local con `pytest`)."""

import csv
import json
import os

from ventas.config import RUTA_DATOS_EJEMPLO, cargar_config, cargar_esperado


def _filas_csv(lote, fichero):
    with open(os.path.join(RUTA_DATOS_EJEMPLO, lote, fichero), encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _lineas_json(lote):
    with open(os.path.join(RUTA_DATOS_EJEMPLO, lote, "pedidos.json"), encoding="utf-8") as f:
        return [l for l in f.read().splitlines() if l.strip()]


def test_existen_todos_los_ficheros_de_cada_lote():
    cfg = cargar_config()
    for lote in cfg["lotes"]:
        for fichero in cfg["ficheros"].values():
            assert os.path.exists(os.path.join(RUTA_DATOS_EJEMPLO, lote, fichero)), (lote, fichero)


def test_esperado_concilia():
    esperado = cargar_esperado()
    for lote in ("carga_01", "carga_02"):
        for tabla, m in esperado[lote].items():
            assert m["leidos"] == m["duplicados"] + m["rechazados"] + m["validos"], (lote, tabla)


def test_filas_leidas_coinciden_con_los_ficheros():
    esperado = cargar_esperado()
    for lote in ("carga_01", "carga_02"):
        assert len(_filas_csv(lote, "clientes.csv")) == esperado[lote]["clientes"]["leidos"]
        assert len(_filas_csv(lote, "productos.csv")) == esperado[lote]["productos"]["leidos"]
        assert len(_lineas_json(lote)) == esperado[lote]["pedidos"]["leidos"]


def test_la_segunda_carga_incluye_una_linea_json_corrupta():
    corruptas = 0
    for linea in _lineas_json("carga_02"):
        try:
            json.loads(linea)
        except json.JSONDecodeError:
            corruptas += 1
    assert corruptas == 1


def test_no_hay_datos_personales_reales():
    for lote in ("carga_01", "carga_02"):
        for fila in _filas_csv(lote, "clientes.csv"):
            email = fila["email"].lower()
            assert "example.com" in email, email
