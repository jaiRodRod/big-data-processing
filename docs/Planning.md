# Planteamiento técnico y mejoras incrementales

## 1. Conjunto base de consultas analíticas (AML)
Definir un conjunto acotado y estable (por ejemplo, 3 consultas) que se ejecute en **todas** las etapas para comparar de forma justa:
- **Q1 — Agregación y filtrado por dimensión:** Volumen y número de operaciones (incluyendo casos marcados como `Is Laundering = 1`) agrupados por divisa o formato de pago, aplicando filtros previos.
- **Q2 — Enriquecimiento con tabla de cuentas (`joins`):** Cruce de transacciones con información de cuentas/entidades para obtener atributos descriptivos (p. ej., banco o titular/cuenta), evaluando si conviene hacer el *join* **antes** de consultar/agregar o **a posteriori** sobre el resultado ya reducido.
- **Q3 — Análisis temporal y de secuencia con `Window`:** Cálculo de métricas por cuenta o entidad ordenadas por instante temporal (`Timestamp`), como actividad acumulada en ventanas, diferencias respecto a operaciones anteriores/siguientes o detección de ráfagas/patrones sospechosos.

## 2. Métricas a observar en cada etapa
- **Tiempo de ejecución** por consulta y/o ejecución completa (indicando si hay repeticiones o calentamiento previo).
- **Volumen de datos** (filas y tamaño en disco/lectura) en los distintos tamaños (*Small*, *Medium*, *Large*).
- **Indicadores de ejecución en Spark:** Plan físico (`.explain()`), etapas (*stages*), *shuffle read/write*, *spill* (si ocurre) y uso de memoria/recursos del entorno (evitando confundir memoria JVM/caché con coste real de la consulta).
- **Nota sobre Parquet:** Separar el tiempo de conversión CSV -> Parquet del tiempo de ejecución de las consultas sobre Parquet.

## 3. Secuencia incremental de mejoras
Cada etapa parte de la anterior (acumulativa), salvo que un cambio empeore el rendimiento y deba ajustarse o revertirse justificadamente:

- **v0 — Baseline inicial:**
  - Lectura directa de CSV (sin tipado explícito previo si se usa inferencia o lectura básica), consultas `Q1`–`Q3` sin optimizaciones específicas y primera toma de tiempos y métricas.
- **v1 — Tipado explícito y esquema (`StructType`):**
  - Definir esquema explícito (`StructType`) al leer los ficheros de entrada (numéricos, cadenas, *timestamp* y etiqueta) para evitar inferencia costosa y conversiones tardías.
  - *Medir y analizar:* Diferencia en tiempo de ingesta/lectura, robustez de tipos y plan de ejecución.
- **v2 — Almacenamiento en formato Parquet:**
  - Persistir los datos normalizados/tipados en **Parquet** (y evaluar particionado si procede) y ejecutar las consultas leyendo Parquet.
  - *Medir y analizar:* Tamaño en disco, tiempo de conversión (separado) vs. tiempo de consulta, *column pruning* y lectura selectiva.
- **v3 — Estrategia de `joins` (orden y *broadcast*):**
  - Comparar *join* antes de la consulta/agregación frente a *join* posterior sobre resultados filtrados/agregados (por ejemplo, resolver agregaciones por cuenta/banco y unir nombres al final), además de probar `broadcast()` cuando la tabla secundaria lo permita.
  - *Medir y analizar:* Cambios en `.explain()`, volumen de datos cruzados y *shuffle*.
- **v4 — Particionado y control de `shuffle`:**
  - Ajustar parámetros y operaciones de particionado (por ejemplo, `spark.sql.shuffle.partitions`, `repartition` / `coalesce` o estrategia de particionado) para equilibrar paralelismo y reducir *shuffle* o *skew*.
  - *Medir y analizar:* Número y tamaño de particiones, *shuffle read/write* y tiempos en *Small*/*Medium*/*Large*.
- **v5 — Optimización de funciones de ventana (`Window`):**
  - Refinar `partitionBy`, `orderBy` y el marco de ventana (*rowsBetween* / *rangeBetween*) en `Q3` para minimizar ordenamientos y movimientos de datos innecesarios.
  - *Medir y analizar:* Impacto en tiempos de `Q3` y en las etapas de ordenación/*shuffle*.