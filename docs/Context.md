# Contexto y objetivo del trabajo — Procesamiento escalable con Spark (IBM AML)

## 1. Marco y entrega
- **Asignatura / bloque:** Procesamiento de datos escalable (Big Data) con Apache Spark.
- **Enfoque elegido:** API de DataFrames / SQL (sin ML), centrado en consultas analíticas sobre blanqueo de capitales (AML), optimización incremental del procesamiento y análisis de rendimiento.
- **Dataset:** IBM Transactions for Anti-Money Laundering (AML) — Kaggle (`ealtman2019/ibm-transactions-for-anti-money-laundering-aml`), trabajando con distintos volúmenes (*Small*, *Medium*, *Large* o los tramos alcanzables en el entorno de pruebas).
- **Fecha límite de entrega:** 8 de diciembre.
- **Entregables obligatorios:**
  1. Fichero `.zip` o repositorio GitHub con el código desarrollado y reproducible.
  2. Informe en PDF con los apartados requeridos y sección de uso de Inteligencia Artificial Generativa (IAG).
  3. Vídeo de **5 minutos** presentando los apartados del informe.

## 2. Objetivo principal
Construir un conjunto de consultas analíticas sobre transacciones financieras y cuentas, establecer una *baseline* medible y aplicar **mejoras incrementales** sobre el procesamiento en Spark.

El objetivo no es únicamente reducir tiempos de ejecución, sino:
- Comprender y explicar **por qué** ocurre cada mejora o limitación a nivel de ejecución en Spark (*lazy evaluation*, planes físicos `.explain()`, particiones, *shuffle*, lectura columnar, *joins* y funciones de ventana).
- Medir de forma consistente el impacto de cada cambio en los volúmenes de datos evaluados.
- Documentar de forma trazable el apoyo de herramientas de IAG durante el desarrollo y el análisis.

## 3. Reglas de trabajo para sesiones con IA
- Mantener coherencia entre nombres de versiones (`v0` a `v5`), consultas (`Q1`, `Q2`, `Q3`...), métricas del informe y guion del vídeo.
- No inventar ni extrapolar métricas no ejecutadas; registrar siempre el entorno, el volumen de datos y si un resultado es medido o pendiente.
- Al pedir ayuda de código o análisis, indicar siempre la versión actual (`v0`–`v5`) y qué hipótesis se quiere comprobar.