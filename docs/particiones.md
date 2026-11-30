# Reparto de particiones y evidencias distribuidas

## Configuración

Un Spark Master coordina tres workers lógicos separados (`worker1`, `worker2`, `worker3`), un core por worker y 3 GiB de memoria anunciada por worker. El driver solicita 3 cores totales y 2 GiB de heap por executor. El master coordina recursos; no procesa datos ni sustituye al driver. El driver y el orquestador son servicios separados y se usan de manera secuencial, no dos escritores concurrentes. Todos comparten un volumen Linux Docker.

- 12 particiones en la prueba de clúster (120 números; cada partición recibe 10 filas).
- `spark.default.parallelism=6`, `spark.sql.shuffle.partitions=6` y coalescencia adaptativa deshabilitada para observar el reparto. AQE puede seguir aplicando otras optimizaciones.
- Bronze histórico: `repartition(6)` antes de escribir Delta; no significa seis directorios físicos.
- Silver histórico y eventos: `repartition(6)` antes de las reglas Scala, para repartir incluso un fixture pequeño.
- Gold: agrupaciones y joins originan shuffles; el plan físico decide el reparto efectivo. No se exige que cada etapa Spark use tres workers: algunas agregaciones son naturalmente de una partición.

## Prueba de clúster

```powershell
lw exec -T driver python src/cluster_check.py
lw exec -T driver cat /data/reports/cluster.json
```

El script usa `mapPartitionsWithIndex`, cuenta filas y calcula un checksum en cada executor. Guarda los IDs de partición, host, número de filas y aplicación Spark de cada intento. Debe observarse una misma ejecución con 12 particiones, 120 filas y tres hostnames distintos. El reparto ideal sería cuatro tareas por worker, pero Spark asigna dinámicamente y **no garantiza** ese reparto exacto. No inventar cifras. El informe conserva hasta tres intentos.

## Evidencia de transformación real Scala

```powershell
lw exec -T driver python src/pipeline.py silver
lw exec -T driver cat /data/reports/silver_partitions.json
```

`DictionaryOutcome` registra `TaskContext.getPartitionId()` y el hostname dentro del `mapPartitions` que transforma las entradas del diccionario. El informe se agrega a partir de esos resultados persistidos. Contiene el ID de aplicación, seis particiones solicitadas, número de particiones de entrada y las filas de cada partición no vacía por host. Una partición vacía no produce outcomes y no aparece en el listado. La suma de `rows` debe reconciliar con `input_rows` y Bronze. Es evidencia de trabajo real de Silver, no solo de la prueba sintética; observar cuántos hosts aparecen. Con una muestra pequeña puede haber menos de tres hosts con datos; repetir con datos reales, sin falsear resultados. No extrapolar este reparto a frecuencia, eventos o Gold, que tienen sus propios stages.

Para obtener informes en Windows:

```powershell
New-Item -ItemType Directory -Force evidencias | Out-Null
lw cp driver:/data/reports/cluster.json ./evidencias/cluster.json
lw cp driver:/data/reports/silver_partitions.json ./evidencias/silver_partitions.json
```

Abre `http://localhost:8080` y, mientras una fase está corriendo, `http://localhost:4040` (o `4041` para el orquestador). Captura Master (3 workers ALIVE), Jobs/Stages, Executors y los informes. Spark UI del driver solo está disponible mientras vive esa aplicación. Si un job termina rápido, prioriza el informe persistido; no fabriques una captura. La ejecución es una prueba académica sobre un solo ordenador, no tres máquinas físicas.

## Tabla para completar con datos medidos

| Aplicación / fase | Host | Particiones con filas | Filas procesadas | Evidencia |
|---|---|---:|---:|---|
| cluster check | worker1 | pendiente | pendiente | cluster.json |
| cluster check | worker2 | pendiente | pendiente | cluster.json |
| cluster check | worker3 | pendiente | pendiente | cluster.json |
| Silver diccionario | worker1 | pendiente | pendiente | silver_partitions.json |
| Silver diccionario | worker2 | pendiente | pendiente | silver_partitions.json |
| Silver diccionario | worker3 | pendiente | pendiente | silver_partitions.json |

Las particiones de ejecución no son particiones de almacenamiento. Delta escribe Parquet y su log transaccional. No aplicamos `partitionBy` físico ni ZORDER automáticamente: para esta muestra puede crear demasiados archivos. Si se exige, medir número/tamaño de archivos y latencia antes/después de una compactación en una copia de Gold.
