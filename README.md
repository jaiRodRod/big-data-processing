# Procesamiento Escalable con Apache Spark — IBM AML

Proyecto de procesamiento de datos escalable (Big Data) centrado en la **API de DataFrames de Apache Spark** sobre el dataset **IBM Transactions for Anti-Money Laundering (AML)** (Kaggle).

Más allá de obtener tiempos de ejecución bajos, el proyecto sigue un enfoque experimental e incremental: se establece una *baseline* medible (`v0`), se aplican mejoras sucesivas (`v1`–`v5`) y se analiza **por qué** cada cambio afecta al comportamiento de Spark (esquema, formato Parquet, estrategia de *joins*, particionado/*shuffle* y funciones de ventana).

---

## 1. Entregables del trabajo (límite: 8 de diciembre)
1. **Código fuente / repositorio:** Scripts o notebooks reproducibles de cada etapa, documentación y resultados de *benchmark*.
2. **Informe en PDF:** Incluye descripción del trabajo, justificación, fuentes de datos, análisis de cada mejora incremental, análisis global/conclusiones y apartado de uso de **Inteligencia Artificial Generativa (IAG)** (herramientas, *prompts*, ventajas y limitaciones).
3. **Vídeo de 5 minutos:** Presentación sintética de los apartados del informe y los hallazgos principales.

---

## 2. Conjunto de consultas analíticas (`Q1`–`Q3`)
Todas las versiones evalúan un mismo núcleo de consultas para comparar en igualdad de condiciones:
- **Q1 — Agregación y filtrado por dimensión:** Filtrado de operaciones y agregación de importes y recuentos (incluyendo casos con `Is Laundering = 1`) agrupados por dimensiones como divisa o formato de pago.
- **Q2 — Enriquecimiento con tabla de cuentas (`joins`):** Cruce de transacciones con metadatos de cuentas para obtener atributos descriptivos (p. ej., entidad bancaria o cuenta), evaluando si conviene hacer el *join* **antes** de consultar/agregar o **a posteriori** sobre el resultado ya reducido, así como el uso de `broadcast()`.
- **Q3 — Análisis temporal y de secuencia con `Window`:** Cálculo de métricas por cuenta o entidad ordenadas por `Timestamp` (acumulados, diferencias entre operaciones consecutivas o actividad en ventanas).

---

## 3. Evolución incremental prevista
Cada etapa parte de la anterior (acumulativa), salvo que un cambio empeore el rendimiento y deba ajustarse o revertirse justificadamente:

| Versión | Enfoque de la etapa | Qué se mide / analiza |
|---|---|---|
| `v0_baseline` | Lectura básica de CSV y ejecución directa de `Q1`–`Q3` | Tiempos iniciales, planes físicos (`.explain()`) y línea base |
| `v1_schema` | Tipado explícito (`StructType`) al cargar los datos | Eliminación de inferencia/conversiones tardías y consistencia de tipos |
| `v2_parquet` | Persistencia y lectura en formato columnar **Parquet** | Tiempo de conversión (medido aparte), tamaño en disco y *column pruning* |
| `v3_joins` | Orden del *join* (antes vs. después) y uso de `broadcast()` | Impacto en *shuffle*, movimiento de datos y planes de ejecución |
| `v4_partitions_shuffle` | Ajuste de particiones y parámetros de *shuffle* | Paralelismo, tamaño de particiones, *shuffle read/write* y escalabilidad |
| `v5_window` | Refinamiento de `partitionBy`, `orderBy` y marcos en `Window` | Coste de ordenación y *shuffle* en `Q3` |

