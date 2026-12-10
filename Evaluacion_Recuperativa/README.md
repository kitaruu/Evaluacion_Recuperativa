# Evaluación Recuperativa 4 — Big Data 2026

**Estudiante:** Cristian Mansilla  
**Institución:** INACAP — Sede Renca  
**Caso asignado:** C — Recuperación Evaluación 4  
**Fecha:** 10 de diciembre de 2026

## 1. Objetivo

Implementar un flujo de captura y procesamiento de observaciones de aeronaves en las proximidades del Aeropuerto Internacional Arturo Merino Benítez (SCL), utilizando Apache Kafka, Spark Structured Streaming, Google Sheets y Looker Studio.

## 2. Arquitectura

API ADS-B → Python → JSONL → Kafka → Spark Structured Streaming → Spark analítico → CSV → Google Sheets → Looker Studio.

**Fuente:** https://api.adsb.lol/v2/point/-33.393/-70.785/150

## 3. Captura de datos

Se implementó `captura_adsb.py` para realizar 30 consultas automatizadas, separadas por intervalos de 10 segundos.

**Resultados:**
- Consultas completadas: 30.
- Observaciones recuperadas: 116.
- Formato de almacenamiento: JSON Lines.
- Campos: `hex`, `flight`, `alt_baro`, `gs`, `lat`, `lon`, `now`.

Cada registro conserva la marca temporal de su respuesta. Se mantienen las observaciones repetidas de una aeronave, puesto que corresponden a distintos momentos de captura.

## 4. Publicación en Apache Kafka

Se creó el tópico `aeronaves_scl_c4` con tres particiones y factor de replicación uno.

El programa `productor_adsb.py` publicó las 116 observaciones como mensajes JSON independientes, utilizando `hex` como clave.

Se verificó la publicación mediante las confirmaciones de partición y offset y mediante un consumidor de consola.

## 5. Procesamiento mediante Spark Structured Streaming

El programa `stream_adsb.py` consumió los mensajes del tópico Kafka utilizando Spark 2.4.0 y el conector Spark–Kafka correspondiente.

Se procesaron 116 registros y se almacenaron como archivos JSON. Se incorporaron campos derivados para altitud en pies, velocidad en nudos y rango de altitud.

## 6. Indicadores

### I1 — Cantidad de observaciones por rango de altitud

| Rango | Observaciones |
|---|---:|
| Alta | 69 |
| Media | 37 |
| Baja | 7 |
| **Total válido** | **113** |

De las 116 observaciones capturadas, 113 cumplieron las condiciones de altitud establecidas. Tres registros quedaron excluidos. No se registraron observaciones clasificadas como `en_tierra`.

### I2 — Velocidad promedio en nudos

| Rango | Observaciones válidas | Velocidad promedio |
|---|---:|---:|
| Alta | 66 | 426,05 |
| Media | 37 | 400,01 |
| Baja | 7 | 217,34 |

El segundo indicador utiliza 110 observaciones con altitud y velocidad válidas, excluyendo registros en tierra y valores inválidos o ausentes.

Los indicadores se calcularon sobre observaciones acumuladas, no sobre aeronaves únicas.

## 7. Google Sheets

Los resultados calculados por Spark se exportaron a archivos CSV y se incorporaron a Google Sheets mediante dos pestañas: `I1_Altitud` e `I2_Velocidad`.

[Consultar indicadores en Google Sheets](https://docs.google.com/spreadsheets/d/1rE2m2dpeDk8PICX0OPEoeWJjRJsOV2QPOmfjIaCy1hs/edit?usp=sharing)

## 8. Dashboard en Looker Studio

Se construyó un dashboard con dos gráficos:

- Cantidad de observaciones por rango de altitud.
- Velocidad promedio en nudos por rango de altitud.

[Consultar dashboard — Monitoreo de Tráfico Aéreo](https://datastudio.google.com/reporting/11179ddb-7eaf-47db-8815-4874175911db)

El dashboard representa un corte histórico. No constituye un monitoreo en tiempo real, dado que la transferencia a Google Sheets fue manual.

## 9. Estructura de entrega

- `codigo/`: programas Python de captura, producción Kafka, streaming y análisis.
- `datos/`: observaciones JSONL, registros de ejecución y archivos CSV de indicadores.
- `evidencias/`: capturas de infraestructura, Kafka, Spark, Google Sheets y Looker Studio.

## 10. Conclusión

Se implementó el flujo completo de captura, publicación, procesamiento y visualización de observaciones aeronáuticas.

Los resultados demuestran la integración de una API externa con Kafka, el procesamiento de eventos mediante Spark Structured Streaming y la generación de indicadores analíticos para su publicación en herramientas de visualización.
