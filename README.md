# Proyecto final DP-750 · Plataforma de ventas y pedidos en Azure Databricks

Pipeline de ingeniería de datos en Databricks con arquitectura **Medallion** (bronze → silver → gold), gobernado con
**Unity Catalog**, con **carga incremental** mediante `MERGE INTO`, **historial de cambios** (SCD Tipo 1 y Tipo 2),
**reglas de calidad** con tabla de rechazos y **tres data marts** para informes.

**Bloques DP-750 implementados:** A (entorno y Unity Catalog) · C (ingesta, limpieza y transformación) ·
D (Delta Lake, modelado e ingesta incremental) · E (calidad de datos y control de errores). Objetivo: **nivel 2 (intermedio)**.

---

## 1. Descripción

**Problema de negocio.** Una tienda ficticia vende por tres canales (web, tienda física y app). Cada cierto tiempo recibe
tres ficheros: clientes, productos y pedidos. Los ficheros llegan con problemas habituales: duplicados, campos vacíos,
formatos inconsistentes, importes negativos, fechas imposibles, referencias a clientes o productos que no existen e incluso
líneas JSON corruptas. Además, los datos cambian entre envíos: los clientes se mudan o cambian de segmento, los productos
cambian de precio y los pedidos avanzan de estado.

**Solución.** Un pipeline en Databricks que:

1. Ingiere cada lote de ficheros sin perder información (bronze).
2. Limpia, tipa, deduplica y valida los datos. Lo válido se incorpora de forma **incremental** y lo inválido se
   guarda aparte con el motivo (silver + calidad).
3. Conserva el **historial** de los cambios de los clientes (SCD2) y mantiene actualizados productos y pedidos.
4. Publica tres data marts listos para consultar (gold).
5. Verifica automáticamente que el resultado es correcto (pruebas y conciliaciones).

**Resultado esperado.** Tras dos cargas, silver contiene 335 pedidos y 842 líneas sin duplicados. Todo registro descartado
está trazado en `calidad.rechazos`, y los importes de gold cuadran exactamente con silver.

## 2. Arquitectura

![Arquitectura](docs/arquitectura.png)

**Recorrido de los datos:**

1. **Llegada:** los ficheros de cada lote se depositan en el volumen `bronze.landing/<lote>/`.
2. **Bronze** (`01_ingesta_bronze`): lectura con esquema explícito, todo como texto, con columnas de control
   (`_lote`, `_fichero`, `_fecha_ingesta`). Escritura idempotente con `replaceWhere`.
3. **Silver** (`02_silver_calidad`): normalización y tipado seguro (`try_cast`), deduplicación por clave, reglas de calidad,
   rechazos a `calidad.rechazos` y `MERGE INTO` de los válidos. Las métricas de cada ejecución van a `calidad.metricas_calidad`.
4. **Gold** (`03_gold_data_marts`): tres data marts y una vista de KPIs recalculados desde silver.
5. **Validación** (`04_validacion`): pruebas automáticas y comparación antes/después con *time travel*.

**Entorno:** workspace de Azure Databricks (trial de 14 días).

**Cómputo:** serverless. Es el adecuado para este caso: volúmenes pequeños y ejecuciones cortas y esporádicas.
Arranca en segundos, se paga solo mientras se usa y no hay que dimensionar ni apagar clústeres. Un clúster clásico
cobraría por máquinas encendidas para procesar unos pocos miles de filas.

## 3. Tecnologías

Azure Databricks · Unity Catalog · Delta Lake · PySpark · Spark SQL · Python · pytest · Git / GitHub

## 4. Instalación y configuración

**Permisos necesarios:** crear catálogos, esquemas, tablas y volúmenes en Unity Catalog. Si el metastore no tiene almacenamiento raíz,
el catálogo se crea desde Catalog Explorer o indicando una *managed location* en el widget `ubicacion_gestionada`.

1. En Databricks: **Workspace → Create → Git folder** con la URL de este repositorio.
2. Abrir `notebooks/00_setup_unity_catalog` y ejecutarlo con cómputo **serverless**. Crea el catálogo, los esquemas,
   el volumen, las tablas y las restricciones.
3. Ejecutar en orden `01` → `02` → `03` → `04` con `lote = carga_01`, y después lo mismo con `lote = carga_02`.
4. (Opcional) `05_ejecutar_tests` para las pruebas unitarias.

Los datos están en el propio repositorio (`data/sample/`). El notebook `01` los copia al volumen para simular su llegada.
La configuración (catálogo, lotes, ficheros) está separada del código, en `config/proyecto.json`.

Guía detallada con resultados esperados y lista de capturas: [docs/guia_ejecucion.md](docs/guia_ejecucion.md).

**Documentación del proyecto:** informe técnico en [docs/proyecto.pdf](docs/proyecto.pdf) y presentación en
[presentation/dp750-project.pptx](presentation/dp750-project.pptx).

**Estructura del repositorio:**

```
├── config/proyecto.json         Parámetros: catálogo, esquemas, lotes y ficheros
├── data/
│   ├── generar_datos.py         Generador determinista de los datos sintéticos
│   └── sample/                  carga_01/ y carga_02/ (CSV + JSON) y esperado.json
├── docs/                        Arquitectura, guía de ejecución, capturas e informe PDF
├── notebooks/                   00 setup · 01 bronze · 02 silver · 03 gold · 04 validación · 05 tests · 99 reset
├── presentation/                Presentación del proyecto (PowerPoint)
├── sql/                         Consultas de análisis, calidad e historial
├── src/ventas/                  Librería reutilizable: reglas, calidad, transformaciones, configuración
└── tests/                       Pruebas unitarias (pytest)
```

## 5. Datos y modelo

**Fuentes** (sintéticas, generadas por `data/generar_datos.py`, sin datos personales reales):

| Fichero | Formato | Contenido |
|---|---|---|
| `clientes.csv` | CSV con cabecera | id, nombre, email, ciudad, segmento, fecha de alta |
| `productos.csv` | CSV con cabecera | id, nombre, categoría, precio de lista, activo |
| `pedidos.json` | JSON por líneas | cabecera del pedido + array anidado de líneas (producto, cantidad, precio, descuento) |

**Lotes:**
- `carga_01`: 60 clientes, 25 productos y 300 pedidos (enero–septiembre de 2026).
- `carga_02`: 9 altas y 5 cambios de clientes, 3 cambios de precio y 3 altas de productos, 41 pedidos nuevos,
  6 pedidos con cambio de estado y 5 pedidos repetidos sin cambios.

**Errores introducidos a propósito** (cada uno lo detecta una regla): duplicados exactos, cliente sin id, email inválido,
segmento desconocido, precio negativo, cliente o producto inexistente, fecha imposible (`2026-13-45`) o futura,
estado no permitido, pedido sin líneas, cantidad 0, negativa o no numérica (`"dos"`), descuento del 150 % y una línea JSON truncada.

**Modelo por capas** (catálogo `dp750_ventas`):

| Esquema | Objeto | Descripción |
|---|---|---|
| bronze | `landing` (volumen) | Ficheros de cada lote |
| bronze | `clientes_raw`, `productos_raw`, `pedidos_raw` | Datos tal como llegan (texto) + control de carga |
| silver | `clientes` | **SCD2**: `cliente_sk`, `fecha_inicio`, `fecha_fin`, `es_actual` |
| silver | `productos` | **SCD1** |
| silver | `pedidos`, `lineas_pedido` | Upsert por clave; líneas con importes calculados |
| calidad | `rechazos`, `metricas_calidad` | Registros descartados con su motivo y métricas de cada ejecución |
| gold | `dm_ventas_mensuales` | Ventas por mes y canal |
| gold | `dm_clientes` | Compras, recencia y nivel de valor por cliente |
| gold | `dm_productos` | Ventas, ranking y cuota por categoría |
| gold | `vw_kpis_generales` | Vista con los indicadores globales |

**Reglas de calidad** (`src/ventas/reglas.py`): formato de claves, email válido, segmento/canal/estado dentro de valores
permitidos, fechas válidas y no futuras, precios y cantidades positivos, descuento entre 0 y 100, JSON bien formado e
integridad referencial (cliente y producto existentes). Como segunda línea de defensa, las tablas silver tienen
**restricciones `CHECK`** de Delta.

**Convenciones de nombres:** snake_case en español · `_raw` en bronze · `dm_` para data marts · `vw_` para vistas ·
prefijo `_` para columnas técnicas. Todas las tablas son *managed*: Unity Catalog gestiona su almacenamiento y su ciclo de vida.
Las tablas externas tienen sentido cuando otros sistemas leen o escriben los mismos ficheros, y aquí no es el caso.

## 6. Ejemplos de ejecución

Resultados de las dos cargas (tabla `calidad.metricas_calidad`):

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

**Qué pasa en la segunda carga:**
- **Clientes (SCD2):** 9 altas + 5 cambios. Cada cambio cierra la versión anterior (5 actualizadas) y crea otra nueva,
  así que hay 14 insertadas. Los 3 clientes repetidos sin cambios no generan escrituras, aunque uno llegue con otro formato
  (mayúsculas y espacios), porque se normaliza antes de calcular la huella.
- **Productos (SCD1):** 3 cambios de precio sobrescriben la fila y 3 altas, entre ellas P013, que se rechazó en la
  carga 1 por precio negativo y llega corregido.
- **Pedidos:** 41 nuevos y 6 actualizados por cambio de estado. Los 5 repetidos no se duplican ni se reescriben.

**Comprobación:** `04_validacion` ejecuta más de 40 pruebas automáticas (conciliación, resultados esperados, unicidad,
integridad, SCD2 y cuadre gold/silver) y termina con error si alguna falla. En la carga 2 pasan las 47. Ejemplo de consulta:

```sql
SELECT lote, tabla, leidos, duplicados, rechazados, validos, insertados, actualizados
FROM dp750_ventas.calidad.metricas_calidad ORDER BY fecha_proceso;
```

### Capturas de las ejecuciones

**Organización en Unity Catalog:** catálogo `dp750_ventas` con sus esquemas.

![Catálogo](docs/capturas/01_catalogo.png)

**Carga 1 · resumen del proceso silver:** coincide exactamente con los resultados esperados.

![Silver carga 1](docs/capturas/02_silver_c1.png)

**Carga 1 · rechazos por regla:** cada error introducido en los datos lo detecta su regla.

![Rechazos carga 1](docs/capturas/03_rechazos.png)

**Gold · data mart de ventas mensuales por canal.**

![Gold](docs/capturas/04_gold.png)

**Carga 2 · resumen del proceso silver:** insertados y actualizados coinciden con los resultados esperados.

![Silver carga 2](docs/capturas/05_silver_c2.png)

**Carga 2 · antes y después:** filas de cada tabla silver antes del MERGE (*time travel*) y después.

![Antes y después](docs/capturas/06_antes_despues.png)

**Carga 2 · historial SCD2:** cada cliente que cambia conserva su versión anterior cerrada y una nueva versión actual.

![Historial SCD2](docs/capturas/07_scd2.png)

**Carga 2 · validación:** 47 de 47 pruebas correctas.

![Validación carga 2](docs/capturas/08_validacion.png)

**Carga 2 · pedidos que cambian de estado** entre la primera y la segunda carga.

![Cambios de estado](docs/capturas/09_estados.png)

**Control de errores:** reprocesar `carga_01` después de `carga_02` se detiene con un error explicativo.

![Error de orden de lotes](docs/capturas/10_error_orden.png)

**Pruebas unitarias:** las 15 pruebas de pytest pasan.

![Pruebas unitarias](docs/capturas/11_tests.png)

## 7. Conclusiones

**Resultado:** las dos cargas reproducen exactamente las métricas de `data/sample/esperado.json`. Tras la carga 2, silver
tiene 72 filas de clientes (67 versiones actuales), 27 productos, 335 pedidos y 842 líneas; `04_validacion` termina con
47 de 47 pruebas correctas y las 15 pruebas unitarias pasan.

**Aprendizajes:**
- Separar el dato tal como llega (bronze) del dato validado (silver) permite rechazar sin perder: todo registro descartado
  se puede revisar y reprocesar.
- `MERGE INTO` con una huella de atributos hace la carga **idempotente**: reejecutar un lote no duplica ni reescribe nada.
- Con SCD2 importa el **orden de los lotes**; el pipeline lo controla y se niega a reprocesar un lote antiguo
  (comprobado al relanzar `carga_01` después de `carga_02`).
- El *time travel* de Delta permite demostrar el antes y el después de una carga sin copias manuales.

**Dificultades y soluciones:**
- El metastore del workspace no tenía almacenamiento raíz y `CREATE CATALOG` fallaba
  (`UC_METASTORE_STORAGE_ROOT_URL_NOT_FOUND`). La primera corrección escribía la ruta `abfss://` en el propio notebook;
  después se cambió para que la *managed location* se pase por widget (la ruta es propia de cada workspace y no debe
  estar en el repositorio), y el notebook omite la creación si el catálogo ya existe.

**Decisiones técnicas para evitar fallos con datos sucios:**
- El modo ANSI de serverless haría fallar un `CAST` con valores inválidos → se usa `try_cast`, que los convierte en NULL
  para que los detecte la regla correspondiente.
- Un JSON truncado detendría la lectura → modo `PERMISSIVE` con columna `_corrupt_record`.

**Mejoras posibles:** orquestar los notebooks con un Lakeflow Job y alertas (bloque F), permisos por grupos y máscaras de
columna para el email (bloque B), ingesta automática con Auto Loader y un join *point-in-time* con la dimensión SCD2 de clientes.
