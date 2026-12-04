# little words ✿ 
v1.1 polyglot

Desde pequeña las palabras han captado mi atención por más simple que pueda sonar. Todo lo que tenga que ver con libros, historias, juegos de palabras como crucigramas o sopa de letras y ahora código me fascina. Asi que a la hora de tener que escoger un tema para encerrar mi contenido aprendido en Big Data en mi Master de IA + Big Data, sabía que no solo esperaba de mi misma un alto nivel técnico sino dejar una parte de mi esencia en cada proyecto, y que little words no seria la excepción. Mi intención principal es no solo reconocer mis aprendizajes y futuras herramientas laborales en este tipo de prácticas sino también reconocerme a mi misma en ellos y que griten mi nombre, considero que el presente proyecto lo hace a la perfección.

Plataforma de ingeniería de datos léxicos en inglés. Combina un diccionario histórico (Kaikki/Wiktextract) y frecuencias de corpus (Wordhoard) con cambios reales de la edición inglesa de Wiktionary. Procesa datos en Apache Spark Standalone (un master y tres workers), conserva tablas Delta Lake Bronze/Silver/Gold y publica una web propia en inglés con buscador, métricas y una sopa de letras.

La versión final de la interfaz está en español y mantiene las palabras y definiciones originales en inglés.

![little words](img/52-web-inicio.png)

## tecnologías

Python · PySpark · Scala Datasets · Spark SQL · Apache Spark 3.5.5 · Delta Lake · Docker Compose · SQLite · FastAPI · HTML, CSS y JavaScript.

## arquitectura

- **Bronze:** ingesta de Kaikki, Wordhoard y eventos de Wikcionario.
- **Silver:** limpieza, normalización, validación y deduplicación con Scala.
- **Gold:** enriquecimiento, agregaciones y tres datamarts con PySpark y SQL.
- **Consumo:** buscador, estadísticas y sopa de letras.
- **Automatización:** productor SSE y orquestador de microlotes con checkpoint.

## resultados

| Indicador | Resultado |
| --- | ---: |
| Registros de diccionario | 50.000 |
| Registros de frecuencia | 85.142 |
| Entradas léxicas Gold | 35.168 |
| Palabras distintas | 25.657 |
| Entradas con frecuencia | 13.558 |
| Candidatas para juegos | 13.194 |

La prueba de automatización pasó de 266 a 971 eventos únicos, sin rechazos ni duplicados en esas mediciones. La cifra de eventos es una captura del 4 de diciembre de 2026, no un total fijo.

## ejecución local

Desde la raíz del proyecto, con Docker Desktop en marcha y todos los archivos de código y pruebas disponibles:

```powershell
function lw { docker compose -p little-words @args }
lw build driver
lw up -d --no-build master worker1 worker2 worker3 driver
lw exec -T driver python src/download.py --mode real --limit 50000
lw exec -T driver python src/pipeline.py all
lw --profile web up -d --no-build web
lw --profile live up -d --no-build producer orchestrator
```

Si el volumen ya contiene los datos procesados, no es necesario repetir la descarga ni el pipeline histórico. El Dockerfile requiere también la carpeta `tests/` de la distribución original.

- Web: [localhost:8000](http://localhost:8000)
- API: [localhost:8000/docs](http://localhost:8000/docs)
- Spark Master: [localhost:8080](http://localhost:8080)

Para detener el entorno conservando los datos:

```powershell
lw --profile "*" down
```

## documentación

- [Desarrollo y evidencias](desarrollo.md)
- [Fuentes y licencias](docs/fuentes.md)
- [Modelo de datos](docs/modelo.md)
- [Distribución de particiones](docs/particiones.md)
- [Datamarts y preguntas de negocio](docs/datamarts_y_preguntas.md)

La muestra histórica no representa todo el diccionario. Los niveles MCER son estimaciones y la actividad de la edición inglesa de Wikcionario incluye páginas de varios idiomas; no actualiza automáticamente las definiciones.
