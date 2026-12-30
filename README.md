# Colombia Power Pulse

[English](#english) · [Español](#español)

## English

Colombia Power Pulse tracks Colombia's electricity market using public XM and IDEAM data.
The first pipeline covers XM's national hourly spot price in COP/kWh.

Dagster orchestrates dlt ingestion of raw Sinergox responses into bronze Delta tables.
dbt reads Delta through DuckDB, tests the hourly model and keeps price revisions by
market hour and ingestion time. A Dagster asset publishes the tested snapshot to silver
with delta-rs. The planned gold layer will feed forecasts, water risk alerts and an
Evidence dashboard. See the [architecture decisions](docs/adr/).

### Run locally

Install [uv](https://docs.astral.sh/uv/) and run from the repository root.
The first run downloads Python 3.12, dependencies and the DuckDB Delta extension.
The job queries XM without credentials for three Colombian market days ending at D−3.

```sh
uv sync
uv run dagster job execute -m power_pulse.definitions -j daily_prices
```

Inspect `data/bronze/prices` and `data/silver/prices`. Keep `data/` between runs
to preserve history. Hour01 starts at 00:00 in Colombia and Hour24 starts at 23:00.
For a local check using a recorded XM response, run `uv run pytest`.

### GitHub Actions

After pushing the workflow to the default branch, open **Actions → Daily prices →
Run workflow**. Check for `RUN_SUCCESS`, the bronze hash check and four passing dbt
tests. Download the `prices` artifact and check both Delta logs. A fresh runner
should produce three bronze responses and 72 hourly rows. Artifacts expire after
seven days. Enable the commented schedule once the lake and run log are durable.

## Español

Colombia Power Pulse sigue el mercado eléctrico colombiano con datos públicos de XM e IDEAM.
La primera carga cubre el precio de bolsa nacional por hora de XM en COP/kWh.

Dagster coordina la ingesta con dlt de las respuestas crudas de Sinergox en tablas
Delta de bronze. dbt lee Delta con DuckDB, prueba el modelo horario y conserva las
revisiones por hora del mercado y momento de ingesta. Un asset de Dagster publica
la tabla validada en silver con delta-rs. La capa gold prevista alimentará los
pronósticos, las alertas de riesgo hídrico y un tablero de Evidence. Consulta las
[decisiones de arquitectura](docs/adr/).

### Ejecución local

Instala [uv](https://docs.astral.sh/uv/) y ejecuta desde la raíz del repositorio.
La primera ejecución descarga Python 3.12, las dependencias y la extensión Delta de
DuckDB. El job consulta XM sin credenciales para tres días del mercado colombiano
hasta D−3 inclusive.

```sh
uv sync
uv run dagster job execute -m power_pulse.definitions -j daily_prices
```

Revisa `data/bronze/prices` y `data/silver/prices`. Conserva `data/` entre
ejecuciones para mantener el historial. Hour01 empieza a las 00:00 en Colombia
y Hour24 a las 23:00. Para probar con una respuesta guardada de XM, ejecuta
`uv run pytest`.

### GitHub Actions

Tras subir el workflow a la rama predeterminada, abre **Actions → Daily prices →
Run workflow**. Comprueba `RUN_SUCCESS`, la validación de hashes de bronze y los
cuatro tests de dbt. Descarga el artefacto `prices` y revisa ambos registros Delta.
Un runner nuevo debería producir tres respuestas en bronze y 72 filas horarias.
Los artefactos caducan a los siete días. Activa el horario comentado cuando el
almacenamiento del lakehouse y el registro de ejecuciones sean persistentes.
