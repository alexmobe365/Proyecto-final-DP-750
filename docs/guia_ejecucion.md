# Guía de ejecución paso a paso y lista de capturas

Tiempo aproximado: 30–40 minutos la primera vez.

## 0. Requisitos

- Workspace de **Azure Databricks** (el proyecto se ha desarrollado en una trial de 14 días) con Unity Catalog y cómputo serverless.
- El repositorio subido a **GitHub**. Lo más sencillo es un repositorio **público**: no contiene secretos ni datos personales reales.

## 1. Traer el repositorio a Databricks (Git folder)

1. En Databricks: **Workspace → Create → Git folder**.
2. Pega la URL del repositorio de GitHub y pulsa **Create Git folder**.
   - Si el repositorio es privado, antes hay que vincular GitHub en **Settings → Linked accounts**.
3. Comprueba que aparecen las carpetas `notebooks/`, `src/`, `data/`, `tests/` y `config/`.

> ¿Por qué un Git folder? Los notebooks importan el código de `src/` y leen `config/` y `data/sample/` con rutas
> relativas al repositorio. Si importas los notebooks uno a uno, esas rutas no existen.

## 2. Ejecutar la carga inicial (`carga_01`)

En cada notebook: conecta el cómputo **Serverless** (arriba a la derecha) y pulsa **Run all**.

| Paso | Notebook | Widgets |
|---|---|---|
| 1 | `00_setup_unity_catalog` | `catalogo = dp750_ventas` (solo la primera vez) |
| 2 | `01_ingesta_bronze` | `lote = carga_01` |
| 3 | `02_silver_calidad` | `lote = carga_01` |
| 4 | `03_gold_data_marts` | — |
| 5 | `04_validacion` | `lote = carga_01` → **todas las pruebas en OK** |

> Si el paso 1 falla con `UC_METASTORE_STORAGE_ROOT_URL_NOT_FOUND...`, el metastore no tiene almacenamiento raíz.
> Crea el catálogo `dp750_ventas` una vez desde **Catalog Explorer → + → Create catalog**, o rellena el widget
> `ubicacion_gestionada` con una ruta `abfss://...` de una *external location* existente, y vuelve a ejecutar.
> El notebook detecta que el catálogo ya existe y continúa.

## 3. Ejecutar la segunda carga (`carga_02`)

Repite los pasos 2 a 5 con `lote = carga_02`. El notebook `04_validacion` mostrará además la comparación
antes/después de la segunda carga.

## 4. Pruebas unitarias

Ejecuta `05_ejecutar_tests`. Instala pytest y lanza las pruebas de `tests/` (deben salir todas en verde).

## 5. Demostraciones opcionales (dan más peso a la presentación)

- **Idempotencia:** vuelve a ejecutar `02_silver_calidad` y `04_validacion` con `carga_02`. El MERGE no inserta
  ni actualiza nada (0 y 0) y aparece la prueba "Reejecución idempotente".
- **Control de errores:** ejecuta `02_silver_calidad` con `carga_01` después de haber procesado `carga_02`.
  El notebook se detiene con un error que explica por qué no se puede reprocesar un lote antiguo.
- **Reinicio:** `99_reset_entorno` con `confirmar = BORRAR` deja el entorno vacío para repetir la demo.

## Resultados esperados

| Lote | Tabla | Leídos | Duplicados | Rechazados | Válidos | Insertados | Actualizados |
|---|---|---:|---:|---:|---:|---:|---:|
| carga_01 | clientes | 63 | 2 | 3 | 58 | 58 | 0 |
| carga_01 | productos | 25 | 0 | 1 | 24 | 24 | 0 |
| carga_01 | pedidos | 303 | 3 | 6 | 294 | 294 | 0 |
| carga_01 | lineas_pedido | 747 | 0 | 5 | 742 | 742 | 0 |
| carga_02 | clientes | 19 | 1 | 1 | 17 | 14 | 5 |
| carga_02 | productos | 7 | 0 | 0 | 7 | 3 | 3 |
| carga_02 | pedidos | 55 | 1 | 2 | 52 | 41 | 6 |
| carga_02 | lineas_pedido | 129 | 0 | 1 | 128 | 100 | 0 |

Totales en silver tras `carga_02`: 72 filas de clientes (67 versiones actuales), 27 productos, 335 pedidos y 842 líneas.

## Lista de capturas para la memoria y la presentación

Guárdalas en `docs/capturas/` con estos nombres. Así se pueden enlazar desde el README y el PDF.

| # | Fichero | Qué capturar |
|---|---|---|
| 01 | `01_catalogo.png` | Catalog Explorer: árbol de `dp750_ventas` con los esquemas bronze, silver, gold y calidad |
| 02 | `02_volumen.png` | Volumen `bronze.landing` con las carpetas `carga_01` y `carga_02` |
| 03 | `03_metadatos.png` | Pestaña *Overview* de `silver.clientes` con los comentarios de las columnas |
| 04 | `04_bronze_c1.png` | `01_ingesta_bronze` (carga_01): tabla "filas_fichero vs filas_bronze" |
| 05 | `05_silver_c1.png` | `02_silver_calidad` (carga_01): resumen de la ejecución |
| 06 | `06_rechazos_c1.png` | `02_silver_calidad` (carga_01): rechazos por regla |
| 07 | `07_gold.png` | `03_gold_data_marts`: un data mart y la vista de KPIs |
| 08 | `08_validacion_c1.png` | `04_validacion` (carga_01): tabla de pruebas y "N / N pruebas correctas" |
| 09 | `09_silver_c2.png` | `02_silver_calidad` (carga_02): resumen con insertados/actualizados |
| 10 | `10_validacion_c2.png` | `04_validacion` (carga_02): pruebas en OK |
| 11 | `11_antes_despues.png` | `04_validacion` (carga_02): tabla filas antes/después |
| 12 | `12_estados.png` | `04_validacion` (carga_02): pedidos que cambian de estado |
| 13 | `13_scd2.png` | `04_validacion` (carga_02): historial SCD2 de clientes |
| 14 | `14_productos_scd1.png` | `04_validacion` (carga_02): productos actualizados / sin cambios |
| 15 | `15_historial_delta.png` | `DESCRIBE HISTORY silver.pedidos` |
| 16 | `16_tests.png` | `05_ejecutar_tests`: salida de pytest |
| 17 | `17_idempotencia.png` | (opcional) reejecución con 0 insertados / 0 actualizados |
| 18 | `18_error_orden.png` | (opcional) error al reprocesar carga_01 fuera de orden |
| 19 | `19_linaje.png` | (opcional) pestaña *Lineage* de `gold.dm_ventas_mensuales` en Catalog Explorer |
| 20 | `20_github.png` | Página del repositorio en GitHub |
