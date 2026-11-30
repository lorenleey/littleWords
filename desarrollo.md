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

### pruebas unitarias

```powershell
lw exec -T driver python -m unittest discover -s tests -v
```

Se superan las seis pruebas unitarias: consultas de la API, carga de datos de prueba, generación de sopas de letras, escritura de eventos, interpretación de SSE y normalización Unicode.

```text
Ran 6 tests in 0.083s

OK
```

La integración completa de Bronze, Silver, Gold y streaming queda pendiente de la demo técnica. Los datos sintéticos se mantendrán separados de los reales.
