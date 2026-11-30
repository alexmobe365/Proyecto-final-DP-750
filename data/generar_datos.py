"""
Generador de datos sintéticos para el proyecto DP-750 (ventas y pedidos).

Genera dos lotes en data/sample/:
  - carga_01: carga inicial (clientes, productos y pedidos de enero a septiembre de 2026)
  - carga_02: segunda carga incremental (altas, cambios, repetidos y nuevos pedidos)

Cada lote incluye errores introducidos A PROPÓSITO para demostrar las reglas de calidad.
Todos los datos son ficticios (dominio de correo example.com, reservado para ejemplos).

Además genera data/sample/esperado.json con los resultados que el pipeline debe producir,
calculados a partir del propio plan de generación. El notebook 04_validacion compara
las métricas reales con este fichero.

Uso:  python data/generar_datos.py
El generador es determinista (semilla fija): siempre produce los mismos ficheros.
"""

import csv
import json
import os
import random
import unicodedata
from datetime import date, timedelta

SEMILLA = 750
R = random.Random(SEMILLA)
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sample")

NOMBRES = ["Lucía", "Hugo", "Martina", "Daniel", "Sofía", "Pablo", "Julia", "Álvaro", "Paula", "Adrián",
           "Carmen", "Javier", "Elena", "Sergio", "Laura", "Diego", "Marta", "Raúl", "Irene", "Jorge",
           "Nerea", "Iván", "Claudia", "Rubén", "Andrea"]
APELLIDOS = ["García", "Fernández", "González", "Rodríguez", "López", "Martínez", "Sánchez", "Pérez",
             "Gómez", "Martín", "Jiménez", "Ruiz", "Hernández", "Díaz", "Moreno", "Muñoz", "Álvarez",
             "Romero", "Navarro", "Torres"]
CIUDADES = ["Madrid", "Barcelona", "Valencia", "Sevilla", "Bilbao", "Zaragoza", "Málaga", "Murcia"]
CANALES = ["web", "tienda", "app"]

PRODUCTOS_BASE = [
    ("Auriculares Bluetooth", "Electrónica", 59.90), ("Smartwatch Deportivo", "Electrónica", 149.00),
    ("Altavoz Portátil", "Electrónica", 79.50), ("Tablet 10 Pulgadas", "Electrónica", 239.00),
    ("Cargador Rápido USB-C", "Electrónica", 24.99), ("Cafetera Express", "Hogar", 129.00),
    ("Juego de Sartenes", "Hogar", 69.90), ("Lámpara de Escritorio", "Hogar", 34.50),
    ("Aspiradora Sin Cable", "Hogar", 189.00), ("Set de Toallas", "Hogar", 29.95),
    ("Esterilla de Yoga", "Deporte", 22.00), ("Mancuernas 10 kg", "Deporte", 45.00),
    ("Bicicleta Estática", "Deporte", 349.00), ("Zapatillas Running", "Deporte", 89.99),
    ("Mochila Trekking", "Deporte", 64.00), ("Chaqueta Impermeable", "Moda", 99.00),
    ("Vaqueros Slim", "Moda", 49.95), ("Camiseta Algodón", "Moda", 14.99),
    ("Bufanda de Lana", "Moda", 19.90), ("Gafas de Sol", "Moda", 75.00),
    ("Novela Histórica", "Libros", 18.50), ("Guía de Viajes", "Libros", 24.00),
    ("Libro de Cocina", "Libros", 29.90), ("Cómic Edición Especial", "Libros", 34.95),
    ("Atlas Ilustrado", "Libros", 39.00),
]


# ----------------------------------------------------------------------------- utilidades
def sin_tildes(texto):
    return "".join(c for c in unicodedata.normalize("NFD", texto) if unicodedata.category(c) != "Mn")


def fecha_aleatoria(inicio, fin):
    return inicio + timedelta(days=R.randint(0, (fin - inicio).days))


def escribir_csv(ruta, columnas, filas):
    os.makedirs(os.path.dirname(ruta), exist_ok=True)
    with open(ruta, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(columnas)
        for fila in filas:
            w.writerow([fila.get(c, "") for c in columnas])


def escribir_json_lines(ruta, registros):
    """Un objeto JSON por línea (formato que Spark lee por defecto). Los str se escriben tal cual."""
    os.makedirs(os.path.dirname(ruta), exist_ok=True)
    with open(ruta, "w", encoding="utf-8") as f:
        for r in registros:
            f.write(r if isinstance(r, str) else json.dumps(r, ensure_ascii=False))
            f.write("\n")


def desordenar_formato(c):
    """Ensucia el formato (mayúsculas, espacios) sin cambiar el valor normalizado."""
    c = dict(c)
    c["nombre"] = "  " + c["nombre"].upper().replace(" ", "   ") + " "
    c["ciudad"] = " " + c["ciudad"].lower() + "  "
    c["email"] = c["email"].upper()
    return c


# ----------------------------------------------------------------------------- clientes
def nuevo_cliente(n, segmento=None, ciudad=None):
    nombre, apellido = R.choice(NOMBRES), R.choice(APELLIDOS)
    return {
        "cliente_id": f"C{n:04d}",
        "nombre": f"{nombre} {apellido}",
        "email": f"{sin_tildes(nombre).lower()}.{sin_tildes(apellido).lower()}{n}@example.com",
        "ciudad": ciudad or R.choice(CIUDADES),
        "segmento": segmento or R.choices(["Particular", "Empresa", "VIP"], weights=[70, 20, 10])[0],
        "fecha_alta": fecha_aleatoria(date(2023, 1, 1), date(2025, 12, 31)).isoformat(),
    }


# Clientes que cambiarán en la carga 2: se fijan sus valores iniciales para que el cambio sea real
FORZADOS_C1 = {2: {"ciudad": "Madrid"}, 5: {"segmento": "Particular"}, 10: {"ciudad": "Sevilla"},
               18: {"segmento": "Particular"}}

clientes = {}
for n in range(1, 61):
    f = FORZADOS_C1.get(n, {})
    clientes[n] = nuevo_cliente(n, segmento=f.get("segmento"), ciudad=f.get("ciudad"))

# ----------------------------------------------------------------------------- productos
productos = {}
for i, (nombre, categoria, precio) in enumerate(PRODUCTOS_BASE, start=1):
    productos[i] = {"producto_id": f"P{i:03d}", "nombre": nombre, "categoria": categoria,
                    "precio_lista": f"{precio:.2f}", "activo": "true"}


# ============================================================================= CARGA 01
def plan_carga_01():
    esperado = {}

    # --- clientes.csv -------------------------------------------------------
    filas = []
    sucios = set(R.sample(range(1, 61), 10)) | {3}  # C0003 siempre con formato sucio
    for n in range(1, 61):
        filas.append(desordenar_formato(clientes[n]) if n in sucios else dict(clientes[n]))
    # Errores introducidos
    filas[22]["email"] = filas[22]["email"].replace("@", "(at)")        # C0023 email inválido
    filas[30]["segmento"] = "Premium"                                    # C0031 segmento inválido
    filas.append(dict(filas[6]))                                         # C0007 duplicado exacto
    filas.append(dict(filas[14]))                                        # C0015 duplicado exacto
    filas.append({"cliente_id": "", "nombre": "Cliente Sin Id", "email": "sin.id@example.com",
                  "ciudad": "Madrid", "segmento": "Particular", "fecha_alta": "2024-05-05"})  # id nulo
    R.shuffle(filas)
    escribir_csv(os.path.join(BASE, "carga_01", "clientes.csv"),
                 ["cliente_id", "nombre", "email", "ciudad", "segmento", "fecha_alta"], filas)
    esperado["clientes"] = dict(leidos=63, duplicados=2, rechazados=3, validos=58,
                                insertados=58, actualizados=0)

    # --- productos.csv ------------------------------------------------------
    filas = [dict(p) for p in productos.values()]
    filas[12]["precio_lista"] = "-15.00"                                 # P013 precio negativo
    filas[1]["categoria"] = "  electrónica"                              # formato sucio (se normaliza)
    filas[10]["categoria"] = "DEPORTE "
    filas[4]["activo"] = "1"
    filas[8]["activo"] = "Sí"
    filas[20]["activo"] = "false"
    escribir_csv(os.path.join(BASE, "carga_01", "productos.csv"),
                 ["producto_id", "nombre", "categoria", "precio_lista", "activo"], filas)
    esperado["productos"] = dict(leidos=25, duplicados=0, rechazados=1, validos=24,
                                 insertados=24, actualizados=0)
    return esperado


CLIENTES_VALIDOS_C1 = [f"C{n:04d}" for n in range(1, 61) if n not in (23, 31)]
PRODUCTOS_VALIDOS_C1 = [i for i in range(1, 26) if i != 13]


def nuevas_lineas(ids_producto, n_min=1, n_max=4):
    elegidos = R.sample(ids_producto, R.randint(n_min, n_max))
    return [{"producto_id": productos[i]["producto_id"],
             "cantidad": R.randint(1, 5),
             "precio_unitario": float(productos[i]["precio_lista"]),
             "descuento_pct": R.choice([0, 0, 0, 5, 10, 15])} for i in elegidos]


def nuevo_pedido(n, cliente_ids, ids_producto, inicio, fin, n_min=1, n_max=4):
    return {"pedido_id": f"PED-{n:06d}",
            "cliente_id": R.choice(cliente_ids),
            "fecha_pedido": fecha_aleatoria(inicio, fin).isoformat(),
            "canal": R.choice(CANALES),
            "estado": R.choices(["entregado", "enviado", "pendiente", "cancelado"], weights=[70, 15, 10, 5])[0],
            "lineas": nuevas_lineas(ids_producto, n_min, n_max)}


pedidos_c1 = {}
for n in range(1, 301):
    n_min = 2 if 50 <= n <= 54 else 1   # pedidos con una línea errónea deben tener al menos 2
    pedidos_c1[n] = nuevo_pedido(n, CLIENTES_VALIDOS_C1, PRODUCTOS_VALIDOS_C1,
                                 date(2026, 1, 1), date(2026, 9, 30), n_min=n_min)

# Pedidos que se modificarán en la carga 2: estados iniciales fijados
ESTADOS_INICIALES = {200: "pendiente", 201: "pendiente", 202: "pendiente", 203: "enviado",
                     204: "enviado", 205: "pendiente"}
ESTADOS_CARGA_02 = {200: "enviado", 201: "entregado", 202: "cancelado", 203: "entregado",
                    204: "entregado", 205: "enviado"}
for n, e in ESTADOS_INICIALES.items():
    pedidos_c1[n]["estado"] = e
for n in (10, 20, 30, 100, 101, 102, 103, 104):          # pedidos "limpios" usados como repetidos
    if pedidos_c1[n]["estado"] == "cancelado":
        pedidos_c1[n]["estado"] = "entregado"

# Errores de cabecera (el pedido completo se rechaza)
pedidos_c1[41]["cliente_id"] = None                     # cliente nulo
pedidos_c1[42]["cliente_id"] = "C9999"                  # cliente inexistente
pedidos_c1[43]["fecha_pedido"] = "2026-13-45"           # fecha imposible
pedidos_c1[44]["fecha_pedido"] = "2027-03-15"           # fecha futura
pedidos_c1[45]["estado"] = "perdido"                    # estado no permitido
pedidos_c1[46]["lineas"] = []                           # pedido sin líneas
# Errores de línea (solo se rechaza la línea)
pedidos_c1[50]["lineas"][1]["cantidad"] = 0
pedidos_c1[51]["lineas"][0]["cantidad"] = -3
pedidos_c1[52]["lineas"][0]["precio_unitario"] = -9.99
pedidos_c1[53]["lineas"][0]["producto_id"] = "P999"     # producto inexistente
pedidos_c1[54]["lineas"][0]["descuento_pct"] = 150      # descuento fuera de rango

RECHAZADOS_CABECERA_C1 = {41, 42, 43, 44, 45, 46}
LINEAS_RECHAZADAS_C1 = 5


def escribir_pedidos_c1(esperado):
    registros = [pedidos_c1[n] for n in range(1, 301)]
    registros += [pedidos_c1[10], pedidos_c1[20], pedidos_c1[30]]   # duplicados exactos
    R.shuffle(registros)
    escribir_json_lines(os.path.join(BASE, "carga_01", "pedidos.json"), registros)
    validos = [n for n in range(1, 301) if n not in RECHAZADOS_CABECERA_C1]
    lineas_leidas = sum(len(pedidos_c1[n]["lineas"]) for n in validos)
    esperado["pedidos"] = dict(leidos=303, duplicados=3, rechazados=6, validos=294,
                               insertados=294, actualizados=0)
    esperado["lineas_pedido"] = dict(leidos=lineas_leidas, duplicados=0, rechazados=LINEAS_RECHAZADAS_C1,
                                     validos=lineas_leidas - LINEAS_RECHAZADAS_C1,
                                     insertados=lineas_leidas - LINEAS_RECHAZADAS_C1, actualizados=0)


# ============================================================================= CARGA 02
def plan_carga_02():
    esperado = {}

    # --- clientes.csv -------------------------------------------------------
    filas = []
    nuevos = {n: nuevo_cliente(n) for n in range(61, 69)}               # 8 altas
    filas += [dict(c) for c in nuevos.values()]
    filas.append(dict(clientes[23]))                                     # C0023 corregido -> alta
    cambios = {2: {"ciudad": "Valencia"}, 5: {"segmento": "VIP"}, 10: {"ciudad": "Bilbao"},
               18: {"segmento": "Empresa"},
               40: {"email": clientes[40]["email"].replace("@example.com", "@empresa.example.com")}}
    for n, cambio in cambios.items():                                    # 5 cambios (SCD2)
        c = dict(clientes[n]); c.update(cambio); filas.append(c)
    filas.append(dict(clientes[1]))                                      # 3 repetidos sin cambios
    filas.append(desordenar_formato(clientes[3]))                        #   (formato distinto, mismo valor)
    filas.append(dict(clientes[4]))
    c69 = nuevo_cliente(69); c69["email"] = "correo-sin-arroba.example.com"
    filas.append(c69)                                                    # C0069 email inválido
    filas.append(dict(nuevos[61]))                                       # duplicado exacto de C0061
    R.shuffle(filas)
    escribir_csv(os.path.join(BASE, "carga_02", "clientes.csv"),
                 ["cliente_id", "nombre", "email", "ciudad", "segmento", "fecha_alta"], filas)
    # SCD2: 9 altas + 5 versiones nuevas = 14 insertadas; 5 versiones cerradas = 5 actualizadas
    esperado["clientes"] = dict(leidos=19, duplicados=1, rechazados=1, validos=17,
                                insertados=14, actualizados=5)

    # --- productos.csv ------------------------------------------------------
    productos[3]["precio_lista"] = "84.90"
    productos[8]["precio_lista"] = "29.99"
    productos[17]["precio_lista"] = "44.95"
    productos[26] = {"producto_id": "P026", "nombre": "Robot de Cocina", "categoria": "Hogar",
                     "precio_lista": "279.00", "activo": "true"}
    productos[27] = {"producto_id": "P027", "nombre": "Raqueta de Pádel", "categoria": "Deporte",
                     "precio_lista": "119.00", "activo": "true"}
    productos[13]["precio_lista"] = f"{PRODUCTOS_BASE[12][2]:.2f}"     # P013 corregido -> alta
    filas = [dict(productos[i]) for i in (3, 8, 17, 26, 27, 13, 1)]     # P001 repetido sin cambios
    escribir_csv(os.path.join(BASE, "carga_02", "productos.csv"),
                 ["producto_id", "nombre", "categoria", "precio_lista", "activo"], filas)
    esperado["productos"] = dict(leidos=7, duplicados=0, rechazados=0, validos=7,
                                 insertados=3, actualizados=3)

    # --- pedidos.json -------------------------------------------------------
    clientes_c2 = CLIENTES_VALIDOS_C1 + [f"C{n:04d}" for n in range(61, 69)] + ["C0023"]
    productos_c2 = PRODUCTOS_VALIDOS_C1 + [13, 26, 27]
    nuevos_ped = {n: nuevo_pedido(n, clientes_c2, productos_c2, date(2026, 10, 1), date(2026, 11, 14))
                  for n in range(301, 341)}                              # 40 pedidos nuevos
    p341 = nuevo_pedido(341, clientes_c2, productos_c2, date(2026, 10, 1), date(2026, 11, 14))
    p341["cliente_id"] = "C0069"                                         # cliente rechazado -> no existe
    p342 = nuevo_pedido(342, clientes_c2, productos_c2, date(2026, 10, 1), date(2026, 11, 14), n_min=2)
    p342["lineas"][1]["cantidad"] = "dos"                                # cantidad no numérica
    modificados = []
    for n, estado in ESTADOS_CARGA_02.items():                           # 6 pedidos con cambio de estado
        p = json.loads(json.dumps(pedidos_c1[n])); p["estado"] = estado; modificados.append(p)
    repetidos = [pedidos_c1[n] for n in (100, 101, 102, 103, 104)]       # 5 repetidos idénticos
    corrupto = '{"pedido_id": "PED-000343", "cliente_id": "C0012", "fecha_pedido": "2026-11-10", "canal": "web", "lineas": [{"producto_id": "P004"'

    registros = list(nuevos_ped.values()) + [p341, p342] + modificados + repetidos + [nuevos_ped[301]]
    R.shuffle(registros)
    registros.insert(len(registros) // 2, corrupto)                     # línea JSON corrupta
    escribir_json_lines(os.path.join(BASE, "carga_02", "pedidos.json"), registros)

    lineas_nuevas = sum(len(p["lineas"]) for p in nuevos_ped.values()) + len(p342["lineas"])
    lineas_existentes = sum(len(p["lineas"]) for p in modificados + repetidos)
    lineas_leidas = lineas_nuevas + lineas_existentes
    esperado["pedidos"] = dict(leidos=55, duplicados=1, rechazados=2, validos=52,
                               insertados=41, actualizados=6)
    esperado["lineas_pedido"] = dict(leidos=lineas_leidas, duplicados=0, rechazados=1,
                                     validos=lineas_leidas - 1, insertados=lineas_nuevas - 1,
                                     actualizados=0)
    return esperado


# ============================================================================= main
def main():
    esperado = {"carga_01": plan_carga_01()}
    escribir_pedidos_c1(esperado["carga_01"])
    esperado["carga_02"] = plan_carga_02()

    e1, e2 = esperado["carga_01"], esperado["carga_02"]
    esperado["totales"] = {
        "carga_01": {"silver.clientes_filas": 58, "silver.clientes_actuales": 58,
                     "silver.productos": 24, "silver.pedidos": 294,
                     "silver.lineas_pedido": e1["lineas_pedido"]["insertados"]},
        "carga_02": {"silver.clientes_filas": 58 + 14, "silver.clientes_actuales": 58 + 9,
                     "silver.productos": 27, "silver.pedidos": 294 + 41,
                     "silver.lineas_pedido": e1["lineas_pedido"]["insertados"] + e2["lineas_pedido"]["insertados"]},
    }
    # Comprobación interna: leidos = duplicados + rechazados + validos
    for lote in ("carga_01", "carga_02"):
        for tabla, m in esperado[lote].items():
            assert m["leidos"] == m["duplicados"] + m["rechazados"] + m["validos"], (lote, tabla, m)

    with open(os.path.join(BASE, "esperado.json"), "w", encoding="utf-8") as f:
        json.dump(esperado, f, ensure_ascii=False, indent=2)
    print(json.dumps(esperado, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
