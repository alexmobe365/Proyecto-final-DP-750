"""Configuración del proyecto: separa los parámetros (catálogo, lotes, ficheros) del código."""

import json
import os

RAIZ_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
RUTA_CONFIG = os.path.join(RAIZ_REPO, "config", "proyecto.json")
RUTA_DATOS_EJEMPLO = os.path.join(RAIZ_REPO, "data", "sample")


def cargar_config(ruta: str = RUTA_CONFIG) -> dict:
    with open(ruta, encoding="utf-8") as f:
        return json.load(f)


def cargar_esperado() -> dict:
    """Resultados esperados calculados por data/generar_datos.py."""
    with open(os.path.join(RUTA_DATOS_EJEMPLO, "esperado.json"), encoding="utf-8") as f:
        return json.load(f)


class Nombres:
    """Construye nombres completos catalogo.esquema.objeto a partir de la configuración.

    Ejemplo:
        n = Nombres(cfg, catalogo="dp750_ventas")
        n.silver("pedidos")  ->  "dp750_ventas.silver.pedidos"
    """

    def __init__(self, cfg: dict, catalogo: str | None = None):
        self.cfg = cfg
        self.catalogo = catalogo or cfg["catalogo"]
        self.esq = cfg["esquemas"]

    def _n(self, esquema: str, objeto: str) -> str:
        return f"{self.catalogo}.{self.esq[esquema]}.{objeto}"

    def bronze(self, t: str) -> str:
        return self._n("bronze", t)

    def silver(self, t: str) -> str:
        return self._n("silver", t)

    def gold(self, t: str) -> str:
        return self._n("gold", t)

    def calidad(self, t: str) -> str:
        return self._n("calidad", t)

    @property
    def ruta_landing(self) -> str:
        """Ruta del volumen donde 'aterrizan' los ficheros de cada lote."""
        return f"/Volumes/{self.catalogo}/{self.esq['bronze']}/{self.cfg['volumen_landing']}"

    def ruta_lote(self, lote: str) -> str:
        return f"{self.ruta_landing}/{lote}"
