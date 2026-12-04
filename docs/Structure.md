# Estructura del informe PDF 

El informe debe cubrir los apartados exigidos con análisis inmediato tras cada mejora:

1. **Portada y resumen ejecutivo:** Título, autores, dataset, versiones evaluadas (`v0`–`v5`) y síntesis de resultados clave.
2. **1. Descripción del trabajo y consultas:** Objetivo, descripción de `Q1`, `Q2` y `Q3` y métricas registradas.
3. **2. Justificación y fuentes de datos:** Motivos para elegir IBM AML y DataFrames API, descripción de ficheros (`transactions`, `accounts`, etc.) y volúmenes probados (*Small*, *Medium*, *Large*).
4. **3. Metodología de benchmarking y baseline (`v0`):** Entorno de ejecución, forma de medir tiempos/recursos y resultados iniciales.
5. **4. Mejoras incrementales y análisis por sección:**
   - **4.1 Tipado explícito (`v1`)** — cambio, resultados y *porqué* técnico.
   - **4.2 Formato Parquet (`v2`)** — conversión vs. consulta, resultados y *porqué* técnico.
   - **4.3 Joins: antes vs. después y broadcast (`v3`)** — resultados y *porqué* técnico.
   - **4.4 Particionado y shuffle (`v4`)** — resultados y *porqué* técnico.
   - **4.5 Funciones de ventana (`v5`)** — resultados y *porqué* técnico.
6. **5. Análisis global y conclusiones:** Comparativa acumulada `v0` -> `v5`, explicación profunda del *porqué* de los resultados, decisiones tomadas y limitaciones del entorno/datos.
7. **6. Uso de Inteligencia Artificial Generativa (IAG):** Herramienta(s) empleada(s), *prompts* desarrollados, ventajas reales en implementación/análisis y limitaciones o errores detectados.