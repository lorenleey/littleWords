# Fuentes, alcance y atribución

## Datos históricos

- **Kaikki, English machine-readable dictionary**, https://kaikki.org/dictionary/English/ . Descarga postprocesada actualmente marcada como deprecada; el código usa la URL publicada en esa página. Alternativa: raw Wiktextract desde https://kaikki.org/dictionary/rawdata.html con filtrado `lang_code=en`. Se preservan los registros originales de la fuente seleccionada; no se redistribuye el dump en el ZIP. Las definiciones proceden de colaboradores de Wiktionary y se procesan con Wiktextract. Atribución académica recomendada por Kaikki: Tatu Ylönen, *Wiktextract: Wiktionary as Machine-Readable Structured Data*, LREC 2022, pp. 1317–1325. https://kaikki.org/ .
- **Wordhoard**, natema, https://github.com/natema/wordhoard , versión v0.1.0, https://github.com/natema/wordhoard/releases/tag/v0.1.0 . CSV de inglés con lema, POS universal, rank, count y CEFR estimado. Dataset CC BY-SA 4.0, código MIT. Atribución completa en https://github.com/natema/wordhoard/blob/main/NOTICE.md . La frecuencia proviene de OpenSubtitles vía FrequencyWords, no de los cambios de Wiktionary. CEFR es una estimación derivada de frecuencia en inglés, no una evaluación pedagógica validada. Si varios lemas comparten grafía pero difieren en POS, se unen por lema normalizado + POS.

## Cambios en tiempo real

- **Wikimedia EventStreams**: https://stream.wikimedia.org/v2/stream/recentchange . Documentación https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service y https://www.mediawiki.org/wiki/API:Recent_changes_stream . Esquema https://github.com/wikimedia/mediawiki-event-schemas/blob/master/jsonschema/mediawiki/recentchange/current.yaml .
- Se recogen cambios de la edición inglesa en namespace principal, tipos edit/new. Esto no implica que el idioma de la palabra editada sea inglés. No identifica vocablos nuevos ni mide frecuencia de uso. No se recuperan revisiones semánticas; es actividad editorial. Se omiten `user`, `comment` y `parsedcomment` antes de persistir por minimización de datos; no se hace seguimiento de editores. El resto se conserva en un sobre JSON con ID, fecha de recepción y modo. Verificar condiciones y licencias de Wikimedia antes de compartir extractos.
- Wikimedia/Wiktionary: https://en.wiktionary.org/wiki/Wiktionary:Copyrights . La licencia habitual de los contenidos textuales es CC BY-SA, con excepciones que deben respetarse. Atribuir colaboradores (incluyendo enlace a la página/historial correspondiente) al redistribuir contenido derivado, mantener la licencia aplicable y consultar las condiciones de los datos específicos. La UI incluye créditos generales y enlaces. CC BY-SA 4.0: https://creativecommons.org/licenses/by-sa/4.0/ . No confundir las licencias del código y de los datos.

## Dependencias y referencias técnicas

- Spark Standalone: https://spark.apache.org/docs/3.5.5/spark-standalone.html
- Spark Structured Streaming: https://spark.apache.org/docs/3.5.5/structured-streaming-programming-guide.html
- Delta Lake: https://docs.delta.io/releases/ (Delta 3.3.x compatible con Spark 3.5.x); https://github.com/delta-io/delta/releases/tag/v3.3.2 .
- Docker Desktop: https://docs.docker.com/desktop/setup/install/windows-install/ . WSL: https://learn.microsoft.com/es-es/windows/wsl/install y https://learn.microsoft.com/es-es/windows/wsl/wsl-config .

## Fixture y resultados

Los archivos pequeños de `fixtures/` fueron redactados para probar la aplicación. Sus definiciones son ejemplos originales y frecuencias ficticias. No constituyen una muestra de Kaikki ni de Wordhoard. Los eventos `--demo` son igualmente artificiales. Usa volúmenes separados para demo y real. No declares que los resultados de demo son datos observados. Los enlaces y esquemas de fuentes han sido consultados, pero no se ha descargado ni medido el stream desde este entorno.
