# Oracle of Polygon

**GitHub repository:** https://github.com/fhtw-bid-2027-big-data/oracle-of-polygon

The bounded Polymarket input is [demo-2026-12-03-soccer](datasets/demo/demo-2026-12-03-soccer/manifest.json). It contains 25 resolved soccer markets, 7,590 taker fills and 7,224 Yes-token history rows. The [sources notebook](notebooks/01_sources_orlando.ipynb) verifies the delivered files and documents the collection criteria. [Five-market integration sample](datasets/demo/demo-2026-12-03-verified/manifest.json)

## Start the demo

Run Compose from the repository root.

```sh
docker compose up -d --build --wait
```

Compose starts Kafka, Spark, MongoDB and ClickHouse. The loader seeds MongoDB with the tracked Polygon lookups, replays the frozen soccer run, and loads the Spark results before Grafana starts. The first launch builds the loader and downloads its dependencies.

When startup finishes, open the [Oracle of Polygon dashboard](http://localhost:3000/d/oracle-polygon/oracle-of-polygon). The one-shot `demo-load` container exits with code 0 after loading the six result tables. Use `docker compose logs demo-load` to see the clean fill count and table counts. Grafana reads `GF_USER` and `GF_PASSWORD` from the local Compose environment. [Environment template](.env.example) · [Rehearsal record](docs/orlando.md#integrated-rehearsal)

The dashboard opens the soccer run in its historical UTC window. Start with the crowd summary and the two charts for calibration and outcomes, then use hourly activity to show the match-day surge. [Panel checks](docs/fatih.md#dashboard-panels) · [10-minute walkthrough](docs/fatih.md#10-minute-crowd-first-walkthrough)

### One command for the whole demo

`./start.sh` brings the stack up, loads the wide run if ClickHouse does not serve it yet, prints both runs side by side and opens the four demo tabs. It falls back to the cached images when the build has no network. Pass `--no-open` to print the URLs instead of opening them.

```sh
./start.sh
```

### Run the wide soccer demo

Start the stack above, then load the wide snapshot into the same Kafka and ClickHouse services.

```sh
docker compose run --rm --no-deps demo-load python -m ingest.start_demo datasets/demo/wide-2026-12-04-soccer
```

The loader uses a separate Kafka topic and ClickHouse run ID for the wide cohort. The wide snapshot has 331 resolved markets, 90,068 taker fills and price history for 330 markets at the cutoff. Its wallet enrichment fields are null because the snapshot ships without Polygon lookups.

| Demo | Grafana | Notebook walkthrough |
| --- | --- | --- |
| Original soccer run | [Original dashboard](http://localhost:3000/d/oracle-polygon/oracle-of-polygon?var-run_id=demo-2026-12-03-soccer&from=1795273200000&to=1796072400000) | [Sources](notebooks/01_sources_orlando.ipynb) · [Spark analytics](notebooks/02_spark_analytics_peyman.ipynb) · [Serving and results](notebooks/03_results_serving_fatih.ipynb) |
| Wide soccer run | [Wide dashboard](http://localhost:3000/d/oracle-polygon/oracle-of-polygon?var-run_id=wide-2026-12-04-soccer&from=1795035600000&to=1796187600000) | [Sources](notebooks/wide-2026-12-04-soccer/01_sources.ipynb) · [Spark analytics](notebooks/wide-2026-12-04-soccer/02_spark_analytics.ipynb) · [Serving and results](notebooks/wide-2026-12-04-soccer/03_results_serving.ipynb) |

A second dashboard, [Auffällige Wallets](http://localhost:3000/d/auffaellige-wallets/auffallige-wallets?var-run_id=wide-2026-12-04-soccer&var-min_trades=5), ranks the repeated wallets by qualifying markets divided by markets traded instead of by count alone, so high-volume traders do not dominate the list. Its `min_trades` variable drops wallets whose rate rests on too few traded markets. All amounts are USD, the collateral Polymarket settles in.

Run the wide notebooks in order. The Spark notebook exports the six result tables to `data/spark/wide-2026-12-04-soccer/results/`. The serving notebook compares those files with ClickHouse and uses Matplotlib for its charts. Install it in the notebook environment with `python -m pip install matplotlib` if needed.

## Set up a local development runtime

Use Python 3.11, Java 17 and Spark 3.5.1 with Scala 2.12. Run the commands from the repository root.

**Windows PowerShell**

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

**Linux, macOS, or WSL (Bash/Zsh)**

```sh
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

For manual replay checks, start just the Kafka broker. The host address is `localhost:9094`. Spark jobs on the Compose network use `kafka:9092`. The replay verification below uses Spark in local mode.

```sh
docker compose up -d --wait kafka
```

## Replay and compare both analyses

Use a fresh topic and checkpoint directory for a new comparison. The following PowerShell commands publish one copy and reread the exact Kafka records. The replay CLI configures `LogAppendTime` for Kafka retention and preserves `trade_utc` inside the JSON value.

```powershell
$env:KAFKA_BOOTSTRAP = 'localhost:9094'
$snapshot = 'datasets/demo/demo-2026-12-03-soccer'
$topic = 'trades-orlando-soccer'
python -m ingest.replay $snapshot --topic $topic
```

From Bash with the Python 3.11 environment activated, launch a fresh Spark process for each phase. Set `KAFKA_BOOTSTRAP` to the broker address reachable from the Spark driver. The first call uses the files as a baseline. The next two calls consume Kafka and restart Spark from the same checkpoint without an additional publish.

```sh
export KAFKA_BOOTSTRAP=localhost:9094
export PYSPARK_PYTHON="$(command -v python)"
export PYSPARK_SUBMIT_ARGS='--master local[2] --repositories https://repo.maven.apache.org/maven2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell'
snapshot=datasets/demo/demo-2026-12-03-soccer
topic=trades-orlando-soccer
work=data/orlando-spark/kafka-soccer
python -m ingest.verify_replay "$snapshot" --report data/orlando-spark/files.json
python -m ingest.verify_replay "$snapshot" --topic "$topic" --work-dir "$work" --report data/orlando-spark/replay-1.json
python -m ingest.verify_replay "$snapshot" --topic "$topic" --work-dir "$work" --report data/orlando-spark/restart.json
```

Publish a second copy and verify that both publishes remain readable. Then run Spark with the same work directory and `--report data/orlando-spark/replay-2.json`.

```powershell
python -m ingest.replay $snapshot --topic $topic
python -m ingest.replay $snapshot --topic $topic --verify-only 2
```

The first Spark read and the restart should each report 7,590 raw fills. The second publish should give 15,180 raw rows and 7,590 duplicate rows. Every phase should agree on 25 markets, 7,590 clean fills, 24 qualifying fills across 13 wallets, zero repeated wallets, and 17 correct majority predictions out of 24 with one tie. The five bin counts in order are 3, 13, 6, 2 and 1. The original trade time range is **21 November 2026 15:24:32 UTC through 30 November 2026 20:14:42 UTC**. [Spark rules and full team run](IMPLEMENTATION.md)

### Spark with Docker Desktop and WSL

The demo laptop ran the Kafka phases from WSL in a container on the Compose network. Start from the repository root in WSL. Set `spark_runtime` to the staged Linux directory containing `env/bin/python` with PySpark 3.5.1 and `java/bin/java` with Java 17. Keep the interpreter that the virtual environment uses under the same directory so the mount preserves its path. Populate `connector_jars` with the JARs resolved by the package command above.

```sh
spark_runtime=/path/to/staged-linux-runtime
connector_jars=/path/to/ivy/jars
spark_in_docker() {
    docker run --rm --user 0 --network oracle-of-polygon_default --entrypoint bash \
        --mount "type=bind,source=$PWD,target=/project" \
        --mount "type=bind,source=$spark_runtime,target=$spark_runtime,readonly" \
        --mount "type=bind,source=$connector_jars,target=/connector,readonly" \
        --workdir /project -e "JAVA_HOME=$spark_runtime/java" \
        -e "PYSPARK_PYTHON=$spark_runtime/env/bin/python" \
        -e KAFKA_BOOTSTRAP=kafka:9092 -e SPARK_LOCAL_IP=127.0.0.1 \
        apache/spark:3.5.1-java17-python3 -c '
            jars=$(printf "%s," /connector/*.jar)
            export PYSPARK_SUBMIT_ARGS="--master local[2] --jars ${jars%,} pyspark-shell"
            exec "$PYSPARK_PYTHON" -m ingest.verify_replay "$@"
        ' -- "$@"
}
```

In the Bash verification commands, replace `python -m ingest.verify_replay` with `spark_in_docker`.

## Recollect source inputs

Review the candidate slugs and the selection query in the manifest. Pass each selected slug as a separate `--slug` argument to `python -m ingest.snapshot` with a new run ID. Use the same ID to resume an interrupted collection from the saved pages in `data/ingest/`. The demo replay reads the frozen files and makes no live source requests. [Collection and file contract](docs/orlando-producer.md)
