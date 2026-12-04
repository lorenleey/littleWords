# Modelo de datos y decisiones de ingeniería

## Rutas físicas

Todas las tablas son Delta Lake en `/data` (volumen Docker Linux compartido). No se necesitan metastore, servicios cloud ni bases de datos externas. Los directorios `raw`, `incoming`, `state`, `bronze`, `silver`, `gold`, `serving`, `reports` tienen responsabilidades distintas. El flujo se ejecuta con un solo driver escritor por fase; no ejecutar procesos Spark de escritura concurrentes. Los workers leen/escriben el mismo volumen.

| Capa | Tabla / archivo | Grano y propósito |
|---|---|---|
| Raw | `raw/dictionary/*.jsonl` | Una línea por entrada de Wiktextract, archivos en bloques de 5000 |
| Raw | `raw/frequency.csv` | CSV Wordhoard inglés original |
| Raw | `raw/manifest.json` | Procedencia, número de líneas, SHA-256, modo |
| Raw | `incoming/events/*.jsonl` | Lotes cerrados de sobres SSE, publicados por rename atómico |
| Bronze | `bronze/dictionary` | Línea JSON original, hash, archivo, fecha de ingesta, modo |
| Bronze | `bronze/frequency` | Campos CSV como texto y metadatos |
| Bronze | `bronze/events` | Sobre original saneado y metadatos; append incremental |
| Silver | `silver/senses` | Acepción identificada por hash de palabra exacta NFC, POS, etimología, glosa, tags y temas |
| Silver | `silver/dictionary_rejects` | Entrada o acepción no válida con motivo, archivo y JSON original |
| Silver | `silver/frequency` | Lema normalizado + POS universal; rank, corpus_count, cefr |
| Silver | `silver/frequency_rejects` | Campos de frecuencia no válidos, con motivo |
| Silver | `silver/events` | Un evento por ID lógico, título, tipo, fecha, bot, revisión y cambio de bytes |
| Silver | `silver/event_rejects` | Eventos no válidos con motivo |
| Gold | `gold/vocabulary_analytics` | POS universal, banda de frecuencia y CEFR estimado; entradas, acepciones, cobertura |
| Gold | `gold/quality_summary`, `gold/quality_reasons` | Controles transversales por unidad y motivo |
| Gold | `gold/lexicon` | Palabra exacta + POS, número de acepciones, hasta 5 glosas, temas, frecuencia opcional |
| Gold | `gold/pos_stats` | Recuentos por POS universal |
| Gold | `gold/frequency_bands` | Recuentos por banda de rank (heurística) |
| Gold | `gold/game_words` | Candidatos de juego por palabra y tema heurístico |
| Gold | `gold/activity` | Ventana temporal de 5 minutos UTC, eventos, nuevas páginas y eventos bot |
| Gold | `gold/edited_pages` | Recuento de eventos únicos por título de página |
| Serving | `serving/lexicon.sqlite` | Snapshot de Gold, acotado a 50k entradas, hasta 1000 candidatos/tema |
| Serving | `serving/activity.json` | Últimas 60 ventanas no vacías, últimas 20 ediciones y top 10 páginas |

## Calidad

La normalización NFC y trim resuelven diferencias de representación sin eliminar mayúsculas ni acentos de la identidad léxica. El lema en minúsculas se usa solo para la unión de frecuencia. Las acepciones se separan mediante flatMap sobre Dataset tipado de Scala; los duplicados semánticamente equivalentes conservan un representante determinista. La glosa se toma de `glosses` o `raw_glosses`; `no-gloss` se rechaza. POS desconocidos se conservan como `X`, sin inventar equivalencias. La unión a frecuencia es LEFT, y la cobertura se publica. No se atribuye calidad perfecta al dataset.

Los temas de juego son reglas sobre palabras presentes en glosas/temas; por ejemplo, una glosa que menciona un animal podría no ser un animal. Se muestran como heurísticos. Para versiones posteriores, se puede enriquecer con categorías Wiktionary, relaciones semánticas o clasificación validada. El MVP conserva el registro completo en Bronze para futuras extensiones (pronunciación, etimología, relaciones, ejemplos, graph).

## Incremental y recuperación

El productor guarda micro-lotes a archivos ocultos temporales y los publica por rename atómico; guarda `Last-Event-ID` después de publicar para reducir pérdidas. Una caída entre publicación y persistencia de cursor puede producir reenvíos. Structured Streaming usa `availableNow` y `maxFilesPerTrigger`; la tabla Bronze de eventos es append-only y el checkpoint registra archivos procesados. Silver deduplica por ID lógico y Gold recalcula agregados de manera determinista. Esto tolera reenvíos lógicos sin duplicar las métricas. No es una garantía de exactly-once extremo a extremo ni un broker de alta disponibilidad; no garantiza recuperar eventos si la fuente deja de conservarlos.

El procesamiento histórico es reconstruible (overwrite de snapshots), sin borrar la cola ni checkpoint. No se aplican particiones físicas por fecha en este MVP porque el volumen pequeño no lo justifica y multiplicaría archivos pequeños. Los bloques históricos y las particiones de ejecución de Spark permiten trabajo distribuido. En muestras grandes medir y decidir compaction/partitioning; no usar un mismo checkpoint con esquemas incompatibles. El orquestador incremental recalcula todo el historial capturado de eventos: correcto y simple para una demo corta, no óptimo para meses de streaming; evolución futura a MERGE por lote, agregados incrementales y retención. `down` conserva los datos, `down -v` los elimina.

## Implementación políglota

Bronze y Gold se procesan con PySpark; Silver histórico y de eventos se ejecuta en JVM con `Dataset[T]`, contratos `case class`, `Option` y reglas serializables. Los JAR se compilan en la imagen Docker. La deduplicación utiliza ventanas deterministas; la unión de frecuencia con el catálogo se realiza en Gold. Ver [reparto de particiones](particiones.md) y [datamarts](datamarts_y_preguntas.md).
