# desarrollo · little words

## fase 0 · preparación del entorno

Se configura WSL y Docker Desktop en Windows para ejecutar Spark en contenedores Linux.

![versión de WSL](img/01-wsl-version.png)

Se prepara `.wslconfig` para asignar recursos al entorno.

![configuración de WSL](img/02-notepad.png)

Se comprueba Docker y Docker Compose con `docker --version`, `docker compose version` y `docker info`. Se resuelven los problemas iniciales de conexión al motor y de reconocimiento del comando en PowerShell.

![configuración de Docker](img/03-docker-conf.png)

## fase 1 · configuración del clúster y preparación de la demo

Se prepara un entorno aislado de Docker Compose para realizar una prueba técnica con datos sintéticos antes de pasar a las fuentes reales.

![configuración de la demo](img/04-config-demo.png)

Se construye la imagen compartida y se inicia Spark Standalone con un master, tres workers y un driver.

```powershell
lw build driver
lw up -d --no-build master worker1 worker2 worker3 driver
lw ps
```

![contenedores del clúster](img/05-workers-creados.png)

Se comprueba la ejecución distribuida con `lw exec -T driver python src/cluster_check.py`. La prueba utiliza 120 valores repartidos en 12 particiones y registra los hosts que ejecutan las tareas en `/data/reports/cluster.json`.

![Spark Master](img/06-spark-master.png)

![informe del clúster](img/07-cluster-json.png)

![validación del clúster](img/08-pass-true.png)

### pruebas unitarias

```powershell
lw exec -T driver python -m unittest discover -s tests -v
```

Se superan las seis pruebas unitarias: consultas de la API, carga de datos de prueba, generación de sopas de letras, escritura de eventos, interpretación de SSE y normalización Unicode.

```text
Ran 6 tests in 0.083s

OK
```

![pruebas unitarias](img/09-pruebas-unitarias.png)

### demo técnica

Se cargan 40 registros sintéticos del diccionario y 34 de frecuencias para probar el pipeline completo en un volumen independiente.

![datos sintéticos](img/10-datos-sinteticos.png)

```powershell
lw exec -T driver python src/pipeline.py all
```

![ejecución del pipeline de prueba](img/11-ejecucion-demo-pipeline.png)

Se corrige el tratamiento del campo `new` en los eventos de Scala y se vuelve a ejecutar el procesamiento.

![corrección del error](img/12-error-corregido.png)

Se revisan los archivos Parquet, la validación y las consultas de negocio.

![archivos Parquet](img/13-ejemplos-parquet.png)

![validación de la demo](img/14-demo-validacion.png)

![preguntas de la demo](img/15-demo-preguntas.png)

Se publica una primera versión de la web con los datos sintéticos para comprobar el explorador y las estadísticas.

![página de inicio](img/16-lading-page.png)

![explorador de palabras](img/17-palabras-base-datos.png)

![análisis de las transformaciones](img/18-analisis-transformacion.png)

## fase 2 · ingesta de datos reales

Se cambia al proyecto `little-words` para separar los datos reales de la demo.

```powershell
function lw { docker compose -p little-words @args }
lw up -d --no-build master worker1 worker2 worker3 driver
```

![cambio de contexto](img/19-cambio-contexto.png)

Se descargan 50.000 registros de Kaikki y 85.142 registros de frecuencia de Wordhoard. La muestra del diccionario corresponde a los primeros 50.000 registros, no a una selección aleatoria.

```powershell
lw exec -T driver python src/download.py --mode real --limit 50000
```

![ingesta real](img/20-ingesta-real.png)

Se comprueban los archivos descargados y el contenido original en JSONL y CSV.

![archivos raw](img/21-archivos-raw.png)

![datos originales](img/22-datos-originales.png)

## fase 3 · capa Bronze con PySpark

Se conservan los registros originales y los metadatos de ingesta en tablas Delta Lake.

```powershell
lw exec -T driver python src/pipeline.py bronze
```

![ingesta Bronze](img/23-bronze-ingesta.png)

![tablas Delta](img/24-bronze-delta.png)

Se realiza una auditoría para detectar registros inválidos, campos ausentes y duplicados antes de la limpieza.

```powershell
lw exec -T driver python src/pipeline.py audit
```

![auditoría Bronze](img/25-bronze-auditoria.png)

## fase 4 · capa Silver con Scala Datasets

Se normalizan las palabras, se separan las acepciones, se validan los registros y se eliminan duplicados mediante Datasets tipados de Scala.

```powershell
lw exec -T driver python src/pipeline.py silver
```

![ejecución de Silver en Spark](img/26-silver-spark.png)

La aplicación finaliza con tres ejecutores, uno por worker.

![aplicación Silver finalizada](img/27-silver-resultados.png)

Se comprueba el reparto de registros y particiones mediante el informe `silver_partitions.json`.

![distribución de particiones](img/28-silver-particiones.png)

## fase 5 · capa Gold con PySpark

Se recupera el volumen de datos reales `little-words_lake` y se continúa desde Silver sin repetir la ingesta.

Se cruzan las palabras limpias con las frecuencias y se generan las tablas analíticas.

```powershell
lw exec -T driver python src/pipeline.py gold
```

![ejecución de Gold en Spark](img/30-gold-spark-master.png)

Se obtienen 35.168 entradas léxicas, 25.657 palabras distintas, 13.558 entradas con frecuencia y 13.194 candidatas para los juegos.

![resultados Gold](img/31-gold-resultados.png)

![tablas Gold](img/32-gold-tablas.png)

![consulta de palabras](img/33-gold-palabras.png)

Se comprueba la unicidad de las claves y la coherencia entre las capas. La validación histórica devuelve `pass: true`.

```powershell
lw exec -T driver python src/pipeline.py verify
```

![validación Gold](img/34-gold-verificacion.png)

## fase 6 · streaming real

Se conecta el productor Python a Wikimedia EventStreams para capturar eventos públicos de la edición inglesa de Wikcionario.

![conexión al streaming](img/35-streaming-conexion.png)

Los eventos se guardan en archivos JSONL y se revisa su contenido antes de procesarlos.

![archivos de eventos](img/36-streaming-archivos.png)

![ejemplo de evento real](img/37-streaming-evento.png)

```powershell
lw exec -T driver python src/pipeline.py live
```

Se ingieren los eventos mediante Structured Streaming, se validan con Scala y se generan agregaciones de actividad con PySpark. Se obtienen 266 eventos únicos, sin rechazos ni duplicados.

![resultados del streaming](img/38-streaming-resultados.png)

![resumen de las capas](img/39-resumen-capas.png)

Se conserva el checkpoint para continuar desde el último archivo procesado.

![checkpoint](img/40-streaming-checkpoint.png)

Se vuelve a ejecutar el pipeline sin capturar nuevos eventos. El total permanece en 266, comprobando que no se vuelven a ingerir los mismos archivos.

![segunda ejecución](img/41-streaming-segunda-ejecucion.png)

La actividad representa ediciones y páginas nuevas de Wikcionario, no cambios automáticos en los significados ni necesariamente palabras inglesas.

## fase 7 · datamarts y preguntas de negocio

Se organizan los datos en tres datamarts: Lexical Explorer, Vocabulary Analytics y Wiktionary Activity.

```powershell
lw exec -T driver python src/pipeline.py questions
```

### 1. categorías gramaticales más frecuentes

Entre las 1.000 entradas más frecuentes disponibles, predominan los sustantivos (45,8 %), seguidos de los verbos (20,6 %) y los adjetivos (14,1 %).

![consulta de categorías gramaticales](img/42-sql-categorias.png)

### 2. distribución por nivel CEFR estimado

El 61,45 % de las entradas no tiene nivel asignado. C2 es el grupo estimado más numeroso entre las clasificadas. Los niveles son estimaciones, no una clasificación oficial.

![consulta de niveles CEFR](img/43-sql-cefr.png)

### 3. actividad editorial

Cinco páginas registran dos eventos cada una durante la captura, entre ellas `drive away` y `laseri`. El resultado describe únicamente el periodo observado.

![consulta de actividad editorial](img/44-sql-actividad.png)

### 4. calidad de los datos

Se descartan 14.610 de las 50.000 entradas del diccionario (29,22 %). El motivo más frecuente registrado es `invalid_json` según el esquema de lectura de Silver. No se descarta ningún registro de frecuencia.

![consulta de calidad](img/45-sql-calidad.png)

## fase 8 · publicación y aplicación web

Se publica Gold en una base SQLite de solo lectura y se exporta la actividad editorial en JSON.

```powershell
lw exec -T driver python src/pipeline.py publish
lw --profile web up -d --no-build web
```

![publicación de Gold](img/46-publicacion-gold.png)

Se comprueba el consumo mediante FastAPI y su documentación interactiva en `localhost:8000/docs`.

![consulta de palabras mediante la API](img/47-api-palabras.png)

![documentación de FastAPI](img/48-api-documentacion.png)

Se mejora la interfaz en español con una estética editorial en crema, verde salvia y rosa. El explorador, las estadísticas y la sopa de letras consumen los datos publicados.

![explorador](img/49-web-explorar.png)

![estadísticas](img/50-web-estadisticas.png)

![sopa de letras](img/51-web-juego.png)

![inicio de little words](img/52-web-inicio.png)

## fase 9 · automatización y orquestación

Se parte de los 266 eventos únicos de la ejecución manual.

![estado inicial](img/53-automatizacion-estado-inicial.png)

```powershell
lw --profile live up -d --no-build producer orchestrator
lw --profile live --profile web ps
```

![servicios activos](img/54-automatizacion-contenedores.png)

El productor recibe eventos continuamente. El orquestador ejecuta Bronze, Silver, Gold y la publicación de actividad, y espera 60 segundos antes del siguiente ciclo.

```powershell
lw logs --tail 100 orchestrator
lw exec -T driver cat /data/state/orchestrator.json
```

![logs del orquestador](img/55-automatizacion-logs.png)

![estado del orquestador](img/56-automatizacino-orquesta.png)

Se comprueba que la API pasa de 266 a 516 y después a 971 eventos únicos, sin rechazos ni duplicados en esas mediciones. La web muestra los cambios recientes de la última publicación y consulta la actividad cada 30 segundos en Estadísticas.

![actualización de la actividad en la web](img/57-automatizacion-web.png)

## fase 10 · cierre y evidencias

Se exportan los informes, el manifiesto y los archivos de consumo para conservar los resultados de la ejecución real.

```powershell
lw cp driver:/data/reports .\exports\reports
lw cp driver:/data/raw/manifest.json .\exports\manifest.json
lw cp driver:/data/serving/lexicon.sqlite .\exports\lexicon.sqlite
lw cp driver:/data/serving/activity.json .\exports\activity.json
```

![archivos exportados](img/58-archivos-importados.png)

Se repiten las seis pruebas unitarias, todas superadas en 0,084 segundos.

```powershell
lw exec -T driver python -m unittest discover -s tests -v
```

![pruebas finales](img/59-tests-finales.png)

Se comprueba el consumo de recursos de los ocho contenedores durante la ejecución.

```powershell
docker stats --no-stream
```

![recursos de Docker](img/60-recursos-docker.png)

Los datos históricos permanecen en el volumen `little-words_lake`. La actividad editorial se actualiza por ciclos y no modifica las definiciones históricas. Para detener el entorno conservando los datos se utiliza `lw --profile "*" down`, sin la opción `-v`.
