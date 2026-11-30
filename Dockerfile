FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark PYSPARK_PYTHON=/usr/local/bin/python PYTHONPATH=/app/src
ENV PATH=$SPARK_HOME/bin:$PATH
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jdk-headless curl ca-certificates procps && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
# Pin the compatible Delta jars in every container; no Maven lookup at runtime.
RUN set -eux; base=https://repo.maven.apache.org/maven2/io/delta; \
    curl --fail --retry 3 -L "$base/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar" -o "$SPARK_HOME/jars/delta-spark_2.12-3.3.2.jar"; \
    curl --fail --retry 3 -L "$base/delta-storage/3.3.2/delta-storage-3.3.2.jar" -o "$SPARK_HOME/jars/delta-storage-3.3.2.jar"
WORKDIR /app
COPY scala/src /app/scala/src
RUN set -eux; mkdir -p /tmp/lw-classes /app/lib; \
    if ! ls "$SPARK_HOME"/jars/scala-compiler-*.jar >/dev/null 2>&1; then \
      version=$(basename $(ls "$SPARK_HOME"/jars/scala-library-*.jar) | sed 's/scala-library-//;s/\.jar$//'); \
      curl --fail --retry 3 -L "https://repo.maven.apache.org/maven2/org/scala-lang/scala-compiler/$version/scala-compiler-$version.jar" -o "/tmp/scala-compiler-$version.jar"; \
    fi; \
    java -cp "$SPARK_HOME/jars/*:/tmp/*" scala.tools.nsc.Main -usejavacp -d /tmp/lw-classes /app/scala/src/SilverJob.scala; \
    jar cf /app/lib/little-words-scala.jar -C /tmp/lw-classes .; rm -rf /tmp/lw-classes
COPY sql /app/sql
COPY src /app/src
COPY web /app/web
COPY fixtures /app/fixtures
COPY tests /app/tests
