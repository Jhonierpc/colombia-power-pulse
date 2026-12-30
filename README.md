# Colombia Power Pulse

[English](#english) · [Español](#español)

## English

Colombia Power Pulse tracks Colombia's electricity market using public [XM
Sinergox](https://servapibi.xm.com.co/) data. Dagster runs 17 metric and entity
combinations. dlt extracts the observations, dbt and DuckDB normalize and test
each batch, and delta-rs persists the Delta tables. See the [architecture
decisions](docs/adr/).

### Run

Install [uv](https://docs.astral.sh/uv/) and work from the repository root.

```sh
uv sync --locked
uv run dagster job execute -m power_pulse.definitions -j daily_xm
uv run pytest
```

Set `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` and `R2_BUCKET`
in the environment or a local `.env` for R2. With all four absent the job writes
to `data/`. The **Daily XM** workflow requires GitHub secrets with those names.
Run it manually and verify `RUN_SUCCESS`, 17 freshness checks and the audit
records before enabling the commented 08:00 Colombia schedule. Keep a single
writer across Actions and manual jobs.

### Backfill

```sh
uv run python -m power_pulse.backfill --metric Gene --start 2000-01-01 --end 2000-01-31 --local
uv run python -m power_pulse.backfill --start 2000-01-01 --end 2026-12-27 --resume
```

The first command forces local storage. The second loads all metrics into the
configured lake. Dates are inclusive. The defaults span 2000-01-01 through the
latest expected day for each metric. Catalogs are current snapshots. Repeat
the same range with `--resume` to skip successful windows of at most 31 days.
Omit it to check for corrections.

### Data and measurements

Daily loads reread 45 days through D−3 for hourly spot prices, demand and
generation and D−1 for reservoirs and inflows. On the first day of each month
the window extends to the start of the six preceding calendar months.

- `bronze/<metric>_<entity>` stores one JSON snapshot per changed day with
  request, UTC ingestion time and hashes. Requests spanning different dates
  can produce the same day hash.
- `silver/<metric>_<entity>` stores changes by day, entity ID, optional hour
  and ingestion time. For an as-of query, filter by the UTC cutoff, select
  the latest version per observation and exclude `removed` rows. Hour01
  begins at 00:00 in Colombia. Blank generation values remain null.
- `audit/runs` records each window, its status, duration, new bronze versions,
  inserted silver rows and latest day. `data/pulse.duckdb` holds the last
  staging batch for `uv run dbt build --profiles-dir .`.

Prices use COP/kWh and energy uses kWh. Percentages are XM fractions multiplied
by 100. Inflows can exceed 100% of the historical mean. XM reported system
reservoir values of 140.638–149.144% in January 2000. Keep these observations
for review. Daily reservoir and river observations use XM names. Catalogs
use codes, deduplicate by code, select the first name in lexical order on
conflict and normalize technology to uppercase.

On 2026-12-30 the 45-day trial stored 634,208 silver rows. R2 held
8,432,462 bytes across bronze, silver and audit, including Delta logs,
catalogs and retry records. The successful daily job took 6 min 7 s after
a partial retry. The first 31-day windows across the 14 dated feeds took
180.9 seconds in total, excluding audit writes. Extrapolating to 9,858
days through 2026-12-27 gives roughly 16 hours of batch work and 1.8 GB
(45-day storage excluding catalogs, scaled by days). This is a planning
estimate. Historical resource counts, API latency, Delta log growth and
additional revisions affect the final result.

## Español

Colombia Power Pulse sigue el mercado eléctrico colombiano con datos públicos
de [XM Sinergox](https://servapibi.xm.com.co/). Dagster ejecuta 17 combinaciones
de métrica y entidad. dlt extrae las observaciones, dbt y DuckDB normalizan y
prueban cada lote y delta-rs persiste las tablas Delta. Consulta las [decisiones
de arquitectura](docs/adr/).

### Ejecución

Instala [uv](https://docs.astral.sh/uv/) y trabaja desde la raíz del repositorio.

```sh
uv sync --locked
uv run dagster job execute -m power_pulse.definitions -j daily_xm
uv run pytest
```

Para usar R2, configura `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`
y `R2_BUCKET` en el entorno o en un archivo local `.env`. Si faltan las cuatro
variables, el job escribe en `data/`. El workflow **Daily XM** exige los cuatro
secretos de GitHub. Ejecútalo manualmente y comprueba `RUN_SUCCESS`, las 17
pruebas de frescura y el registro de ejecuciones antes de activar el horario
comentado de las 08:00 de Colombia. Mantén un solo escritor entre Actions y
las cargas manuales.

### Carga histórica

```sh
uv run python -m power_pulse.backfill --metric Gene --start 2000-01-01 --end 2000-01-31 --local
uv run python -m power_pulse.backfill --start 2000-01-01 --end 2026-12-27 --resume
```

El primer comando fuerza el almacenamiento local. El segundo carga todas
las métricas en el lakehouse configurado. Las fechas son inclusivas. Por
defecto se carga desde el 2000-01-01 hasta el último día esperado por métrica.
Los catálogos reflejan el momento de la consulta. Repite el mismo rango con
`--resume` para saltar los tramos exitosos de hasta 31 días. Omite esa opción
para buscar correcciones.

### Datos y mediciones

La carga diaria relee 45 días hasta D−3 para precio de bolsa, demanda y
generación y hasta D−1 para embalses y aportes. El primer día de cada mes
amplía la ventana al inicio de los seis meses calendario anteriores.

- `bronze/<métrica>_<entidad>` conserva un JSON por día modificado con la
  petición, hora de ingesta UTC y hashes. El hash del día es independiente
  del rango de la petición.
- `silver/<métrica>_<entidad>` guarda cambios por día, identificador, hora
  opcional e instante de ingesta. Para consultar qué se sabía en una fecha,
  filtra por el corte UTC, selecciona la última versión por observación y
  excluye las filas con `removed`. Hour01 comienza a las 00:00 de Colombia.
  Los valores vacíos de generación se conservan como nulos.
- `audit/runs` registra el tramo, estado, duración, versiones nuevas de
  bronze, filas insertadas en silver y último día. `data/pulse.duckdb`
  contiene el último lote para `uv run dbt build --profiles-dir .`.

Los precios usan COP/kWh y la energía usa kWh. Los porcentajes son las
fracciones de XM multiplicadas por 100. Los aportes pueden superar el 100 %
de la media histórica. XM reportó entre 140,638 % y 149,144 % de volumen útil
del sistema en enero de 2000. Se conservan para revisión. Las observaciones
diarias de embalses y ríos usan nombres de XM. Los catálogos se deduplican
por código, eligen el primer nombre en orden alfabético ante conflictos y
normalizan la tecnología a mayúsculas.

El 2026-12-30 la prueba de 45 días dejó 634.208 filas en silver. R2 ocupó
8.432.462 bytes entre bronze, silver y auditoría, incluidos los logs Delta,
catálogos y reintentos. El job diario exitoso tardó 6 min 7 s tras una carga
parcial. Los primeros tramos de 31 días de las 14 series con histórico
sumaron 180,9 segundos sin contar la escritura de auditoría. Al extrapolar
a los 9.858 días hasta el 2026-12-27 se estiman unas 16 horas de procesamiento
y 1,8 GB (volumen de 45 días sin catálogos, escalado por días). El resultado
depende del número histórico de recursos, la latencia de XM, el crecimiento
de los logs Delta y las revisiones adicionales.
