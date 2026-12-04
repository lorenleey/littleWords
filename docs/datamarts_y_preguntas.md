# Tres datamarts y cuatro preguntas analíticas

Inspirado en el notebook `Caso_Practico_Medallion_Polyglot_v3.ipynb`, ejercicios 4 y 5 (Gold PySpark y cuatro preguntas Spark SQL). Aquí el dominio es léxico, no logístico. Los datamarts son tres productos lógicos con tablas Delta físicas y vistas temporales Spark SQL; no se requiere un metastore compartido. Las tablas de calidad son transversales, no un cuarto datamart de negocio.

| Datamart | Tablas Delta (ruta bajo /data) | Grano | Métricas / atributos | Consumo |
|---|---|---|---|---|
| 1. Lexical Explorer | `gold/lexicon`, `gold/game_words` | Palabra exacta NFC + POS; candidatos por palabra + tema | Acepciones, glosas, frecuencia, CEFR estimado, temas | Explore y Play |
| 2. Vocabulary Analytics | `gold/vocabulary_analytics`, `gold/pos_stats`, `gold/frequency_bands` | POS universal × banda de frecuencia × CEFR estimado (o unknown) | Entradas, acepciones, cobertura de frecuencia, mejor rank | Analytics |
| 3. Wiktionary Activity | `gold/activity`, `gold/edited_pages` | Ventana UTC de 5 min; título de página | Ediciones únicas, nuevas páginas, bots | Analytics en actualización periódica |

Tablas auxiliares: `gold/quality_summary` (unidad de entrada y frecuencia), `gold/quality_reasons` (unidad y motivo). Se conservan todas las acepciones en Silver; el explorador muestra hasta cinco glosas. Una misma grafía con varios POS cuenta como varias entradas léxicas. La frecuencia corresponde al corpus de Wordhoard, no al número de ediciones. CEFR es una estimación de la fuente y los valores ausentes o fuera de A1–C2 quedan como `unknown`; no se imputa un nivel.

## Consultas SQL

Ejecutar **después de Gold y de al menos una ejecución live**, incluso si aún no hay eventos reales. En la terminal PowerShell con la función `lw` definida:

```powershell
lw exec -T driver python src/pipeline.py questions
lw exec -T driver cat /data/reports/business_questions.json
```

Se leen las tablas Delta, se registran vistas temporales y se ejecutan los cuatro archivos de `sql/` en Spark SQL. Los resultados se muestran y se guardan en JSON; repetir tras nuevas capturas. No se inventan resultados de negocio.

| Pregunta | SQL | Cómo interpretar |
|---|---|---|
| 1. ¿Qué categorías gramaticales predominan entre las 1.000 entradas léxicas más frecuentes? | `q1_pos_top_frequency.sql` | Solo entradas con rank conocido; si hay menos de 1.000 se usan todas las disponibles. Desempate por palabra y POS. Porcentaje sobre el top observado. |
| 2. ¿Cómo se distribuye el vocabulario por CEFR estimado? | `q2_cefr.sql` | Conteo y porcentaje de todas las entradas, incluyendo unknown. Cobertura explícita. |
| 3. ¿Qué páginas de la edición inglesa de Wiktionary reciben más actividad editorial? | `q3_editorial_activity.sql` | Top 10 por eventos únicos en el historial capturado, incluyendo bots (conteo aparte). No equivale a uso lingüístico ni a palabras de idioma inglés. |
| 4. ¿Qué porcentaje de registros Bronze se descarta al pasar a Silver y por qué? | `q4_quality.sql` | Entrada de diccionario descartada si no produce ninguna acepción válida; frecuencia descartada por regla de validación. Separar denominadores; duplicados se informan aparte. |

En Q4 las filas de motivos repiten la tasa de su unidad: **no sumar los porcentajes ni las ocurrencias de acepciones como si fueran entradas descartadas**. Una entrada con una glosa válida y otra inválida se conserva; las glosas inválidas siguen registrándose. El informe `silver.json` incluye duplicados de acepciones y de frecuencia por separado. La auditoría Bronze usa banderas que pueden solaparse.

## Evidencias e informe

- Captura de cada consulta con nombre y resultados reales.
- Para Q1–Q2, mostrar tamaño y alcance de la muestra y cobertura de frecuencia.
- Para Q3, anotar fechas UTC y duración de captura, y si fue demo o real.
- Para Q4, mostrar `bronze_audit.json`, `silver.json` y la tabla de motivos.
- Escribir una conclusión basada en los resultados obtenidos; no extrapolar la muestra a todo el idioma.
