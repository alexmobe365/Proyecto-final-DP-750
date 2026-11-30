"""Reglas de calidad por tabla.

Cada regla es  nombre -> expresión SQL que debe ser VERDADERA para que el registro sea válido.
Si la expresión da FALSE o NULL, el registro incumple la regla (ver calidad.aplicar_reglas).
Las reglas se evalúan DESPUÉS de normalizar y tipar, así un valor no convertible (p. ej. una
fecha '2026-13-45' o una cantidad 'dos') llega como NULL y la regla correspondiente lo detecta.
"""

ESTADOS_VALIDOS = ("pendiente", "enviado", "entregado", "cancelado")
CANALES_VALIDOS = ("web", "tienda", "app")
SEGMENTOS_VALIDOS = ("Particular", "Empresa", "VIP")


def _lista(valores) -> str:
    return ", ".join(f"'{v}'" for v in valores)


REGLAS_CLIENTES = {
    "cliente_id_formato": "cliente_id RLIKE '^C[0-9]{4}$'",
    "nombre_no_vacio": "length(nombre) > 0",
    "email_valido": "email RLIKE '^[^@ ]+@[^@ ]+[.][a-z]{2,}$'",
    "segmento_valido": f"segmento IN ({_lista(SEGMENTOS_VALIDOS)})",
    "fecha_alta_valida": "fecha_alta <= current_date()",
}

REGLAS_PRODUCTOS = {
    "producto_id_formato": "producto_id RLIKE '^P[0-9]{3}$'",
    "nombre_no_vacio": "length(nombre) > 0",
    "categoria_no_vacia": "length(categoria) > 0",
    "precio_positivo": "precio_lista > 0",
    "activo_valido": "activo IS NOT NULL",
}

REGLAS_PEDIDOS = {
    "json_bien_formado": "_corrupt_record IS NULL",
    "pedido_id_formato": "pedido_id RLIKE '^PED-[0-9]{6}$'",
    "cliente_id_no_nulo": "cliente_id IS NOT NULL",
    "cliente_existe": "_cliente_existe",
    "fecha_valida": "fecha_pedido BETWEEN DATE'2020-01-01' AND current_date()",
    "canal_valido": f"canal IN ({_lista(CANALES_VALIDOS)})",
    "estado_valido": f"estado IN ({_lista(ESTADOS_VALIDOS)})",
    "tiene_lineas": "size(lineas) > 0",
}

REGLAS_LINEAS = {
    "producto_existe": "_producto_existe",
    "cantidad_positiva": "cantidad > 0",
    "precio_positivo": "precio_unitario > 0",
    "descuento_en_rango": "descuento_pct BETWEEN 0 AND 100",
}
