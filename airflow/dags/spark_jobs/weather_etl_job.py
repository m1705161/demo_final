"""
Weather pipeline - PySpark job for the medallion layers raw -> dds -> ods -> dm.

One script is reused by four Airflow tasks (one SparkApplication per layer):

    raw : append-only Iceberg table with the original Open-Meteo JSON payloads
    dds : cleaned, typed and deduplicated 15-minute observations (history)
    ods : current operational state - one row per city (MERGE upsert)
    dm  : analytical mart - hourly aggregates per city (MERGE upsert)

Почему один скрипт и Spark, а не разные коннекторы на слой:
- Open-Meteo отдаёт JSON; в образе Spark уже есть Iceberg runtime
  (iceberg-spark-runtime-3.5_2.12-1.10.1 + iceberg-aws-bundle), Hadoop S3A
  и поддержка Iceberg SQL MERGE - поэтому весь путь raw -> dm делается
  одним движком без промежуточных внешних систем.
- Слой raw намеренно пишется как текст (raw_payload), а не как распарсенные
  колонки: если изменится схема API или правила очистки, данные всегда можно
  перечитать и пересобрать dds/ods/dm из исходников.
- Iceberg REST-каталог в Polaris (warehouse demo) даёт ACID MERGE и версии
  таблиц, поэтому повторный запуск DAG за те же 15 минут идемпотентен:
  raw чистит и вставляет строки своего ingest_ts, dds/ods/dm делают MERGE.
- Секреты (Polaris OAuth2 client и S3-ключи) не зашиты в код: их передаёт
  Airflow, читая secret'ы namespace demo в SparkApplication/ConfigMap.
"""
import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

RAW_TABLE = "iceberg.raw.weather_api_events"
DDS_TABLE = "iceberg.dds.weather_observations"
ODS_TABLE = "iceberg.ods.weather_city_current"
DM_TABLE = "iceberg.dm.weather_city_hourly"

# Схема ответа Open-Meteo /v1/forecast?current=...
CURRENT_SCHEMA = T.StructType([
    T.StructField("time", T.StringType()),
    T.StructField("interval", T.IntegerType()),
    T.StructField("temperature_2m", T.DoubleType()),
    T.StructField("relative_humidity_2m", T.IntegerType()),
    T.StructField("apparent_temperature", T.DoubleType()),
    T.StructField("precipitation", T.DoubleType()),
    T.StructField("rain", T.DoubleType()),
    T.StructField("snowfall", T.DoubleType()),
    T.StructField("weather_code", T.IntegerType()),
    T.StructField("cloud_cover", T.IntegerType()),
    T.StructField("surface_pressure", T.DoubleType()),
    T.StructField("wind_speed_10m", T.DoubleType()),
    T.StructField("wind_direction_10m", T.IntegerType()),
])

PAYLOAD_SCHEMA = T.StructType([
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("timezone", T.StringType()),
    T.StructField("current", CURRENT_SCHEMA),
])


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--layer", required=True, choices=["raw", "dds", "ods", "dm"])
    parser.add_argument("--run-ts", required=True, help="UTC timestamp 'YYYY-MM-DD HH:MM:SS'")
    parser.add_argument("--input-paths", default="", help="comma separated s3a:// files (raw only)")
    return parser.parse_args()


def _table_exists(spark, fq_table):
    try:
        spark.table(fq_table)
        return True
    except Exception:
        return False


def _run_ts_literal(run_ts):
    # run_ts приходит из Airflow в UTC без таймзоны; литерал безопасен,
    # т.к. формат контролирует DAG.
    return f"TIMESTAMP '{run_ts}'"


# ---------------------------------------------------------------------------
# raw: сырое событие как есть + метаданные загрузки
# ---------------------------------------------------------------------------
def run_raw(spark, args):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.raw")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {RAW_TABLE} (
            ingest_ts    TIMESTAMP NOT NULL COMMENT 'время запуска пайплайна (UTC)',
            source       STRING    NOT NULL COMMENT 'источник данных',
            city         STRING    NOT NULL COMMENT 'город (slug из имени файла)',
            raw_payload  STRING    NOT NULL COMMENT 'исходный JSON ответа API без изменений'
        ) USING iceberg
        PARTITIONED BY (days(ingest_ts))
        """
    )

    paths = [p.strip() for p in args.input_paths.split(",") if p.strip()]
    if not paths:
        raise ValueError("raw layer requires --input-paths")

    # wholetext=true: один файл = одна строка, payload сохраняем целиком,
    # без парсинга и потерь - это ключевое свойство raw-слоя.
    staged = (
        spark.read.option("wholetext", "true").text(paths)
        .withColumn("file", F.input_file_name())
        .withColumn("city", F.regexp_extract(F.col("file"), r"/([^/]+)\.json$", 1))
        .select(
            F.lit(args.run_ts).cast("timestamp").alias("ingest_ts"),
            F.lit("open-meteo").alias("source"),
            F.col("city"),
            F.col("value").alias("raw_payload"),
        )
    )

    rows = staged.count()
    if rows == 0:
        raise RuntimeError(f"no staged raw rows found in {paths}")

    # Идемпотентность ретраев: убираем строки этого же запуска, затем append.
    if _table_exists(spark, RAW_TABLE):
        spark.sql(
            f"DELETE FROM {RAW_TABLE} WHERE ingest_ts = {_run_ts_literal(args.run_ts)}"
        )
    staged.writeTo(RAW_TABLE).append()
    print(f"[raw] appended {rows} raw events to {RAW_TABLE}")


# ---------------------------------------------------------------------------
# dds: детальный очищенный слой (история наблюдений)
# ---------------------------------------------------------------------------
def run_dds(spark, args):
    if not _table_exists(spark, RAW_TABLE):
        raise RuntimeError(f"source table {RAW_TABLE} does not exist, run raw first")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.dds")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {DDS_TABLE} (
            city                    STRING    NOT NULL,
            latitude                DOUBLE,
            longitude               DOUBLE,
            timezone                STRING,
            observed_at             TIMESTAMP NOT NULL COMMENT 'время наблюдения (UTC)',
            temperature_c           DOUBLE,
            apparent_temperature_c  DOUBLE,
            relative_humidity_pct   INT,
            precipitation_mm        DOUBLE,
            rain_mm                 DOUBLE,
            snowfall_cm             DOUBLE,
            weather_code            INT,
            cloud_cover_pct         INT,
            surface_pressure_hpa    DOUBLE,
            wind_speed_kmh          DOUBLE,
            wind_direction_deg      INT,
            ingestion_ts            TIMESTAMP,
            source                  STRING
        ) USING iceberg
        PARTITIONED BY (days(observed_at))
        """
    )

    raw = spark.table(RAW_TABLE).filter(
        F.col("ingest_ts") == F.lit(args.run_ts).cast("timestamp")
    )

    parsed = raw.select(
        "city", "ingest_ts", "source",
        F.from_json("raw_payload", PAYLOAD_SCHEMA).alias("j"),
    )

    flat = parsed.select(
        "city", "ingest_ts", "source",
        F.col("j.latitude").alias("latitude"),
        F.col("j.longitude").alias("longitude"),
        F.col("j.timezone").alias("timezone"),
        F.to_timestamp(F.col("j.current.time")).alias("observed_at"),
        F.col("j.current.temperature_2m").cast("double").alias("temperature_c"),
        F.col("j.current.apparent_temperature").cast("double").alias("apparent_temperature_c"),
        F.col("j.current.relative_humidity_2m").cast("int").alias("relative_humidity_pct"),
        F.col("j.current.precipitation").cast("double").alias("precipitation_mm"),
        F.col("j.current.rain").cast("double").alias("rain_mm"),
        F.col("j.current.snowfall").cast("double").alias("snowfall_cm"),
        F.col("j.current.weather_code").cast("int").alias("weather_code"),
        F.col("j.current.cloud_cover").cast("int").alias("cloud_cover_pct"),
        F.col("j.current.surface_pressure").cast("double").alias("surface_pressure_hpa"),
        F.col("j.current.wind_speed_10m").cast("double").alias("wind_speed_kmh"),
        F.col("j.current.wind_direction_10m").cast("int").alias("wind_direction_deg"),
    )

    total = flat.count()

    # Правила качества: отбрасываем строки без обязательных полей и
    # физически невозможные значения (защита витрин от мусора API).
    clean_condition = (
        F.col("observed_at").isNotNull()
        & F.col("temperature_c").isNotNull()
        & F.col("temperature_c").between(-80.0, 60.0)
        & F.col("relative_humidity_pct").between(0, 100)
        & F.col("cloud_cover_pct").between(0, 100)
        & F.col("surface_pressure_hpa").between(800.0, 1100.0)
        & F.col("wind_speed_kmh").between(0.0, 250.0)
        & F.col("wind_direction_deg").between(0, 360)
        & F.col("precipitation_mm").isNotNull()
        & (F.col("precipitation_mm") >= 0.0)
    )
    valid = flat.filter(clean_condition)
    rejected = total - valid.count()

    # Дедупликация внутри батча: один город + одно время наблюдения = одна строка,
    # при повторе берём самую свежую загрузку.
    w = Window.partitionBy("city", "observed_at").orderBy(F.col("ingest_ts").desc())
    deduped = (
        valid.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    dds_src = deduped.select(
        "city", "latitude", "longitude", "timezone", "observed_at",
        "temperature_c", "apparent_temperature_c", "relative_humidity_pct",
        "precipitation_mm", "rain_mm", "snowfall_cm", "weather_code",
        "cloud_cover_pct", "surface_pressure_hpa", "wind_speed_kmh",
        "wind_direction_deg",
        F.col("ingest_ts").alias("ingestion_ts"),
        "source",
    )
    dds_src.createOrReplaceTempView("dds_src")
    spark.sql(
        f"""
        MERGE INTO {DDS_TABLE} AS t
        USING dds_src AS s
        ON t.city = s.city AND t.observed_at = s.observed_at
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    print(f"[dds] parsed={total} rejected={rejected} merged={deduped.count()}")


# ---------------------------------------------------------------------------
# ods: операционный слой - актуальное состояние по каждому городу
# ---------------------------------------------------------------------------
def run_ods(spark, args):
    if not _table_exists(spark, DDS_TABLE):
        raise RuntimeError(f"source table {DDS_TABLE} does not exist, run dds first")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.ods")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {ODS_TABLE} (
            city                    STRING    NOT NULL,
            latitude                DOUBLE,
            longitude               DOUBLE,
            observed_at             TIMESTAMP NOT NULL,
            temperature_c           DOUBLE,
            apparent_temperature_c  DOUBLE,
            relative_humidity_pct   INT,
            precipitation_mm        DOUBLE,
            wind_speed_kmh          DOUBLE,
            wind_direction_deg      INT,
            weather_code            INT,
            weather_group           STRING,
            feels_like_band         STRING,
            wind_band               STRING,
            is_precipitation        BOOLEAN,
            updated_at              TIMESTAMP
        ) USING iceberg
        """
    )

    dds = spark.table(DDS_TABLE)
    latest_window = Window.partitionBy("city").orderBy(
        F.col("observed_at").desc(), F.col("ingestion_ts").desc()
    )
    latest = (
        dds.withColumn("rn", F.row_number().over(latest_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # Производные бизнес-атрибуты: категории WMO-кода, ощущаемая температура,
    # сила ветра и флаг осадков - то, что удобно читать потребителям ODS.
    enriched = latest.select(
        "city", "latitude", "longitude", "observed_at",
        "temperature_c", "apparent_temperature_c", "relative_humidity_pct",
        "precipitation_mm", "wind_speed_kmh", "wind_direction_deg", "weather_code",
        F.when(F.col("weather_code").isNull(), "unknown")
         .when(F.col("weather_code") == 0, "clear")
         .when(F.col("weather_code").isin(1, 2, 3), "partly_cloudy")
         .when(F.col("weather_code").isin(45, 48), "fog")
         .when(F.col("weather_code").isin(51, 53, 55, 56, 57), "drizzle")
         .when(F.col("weather_code").isin(61, 63, 65, 66, 67), "rain")
         .when(F.col("weather_code").isin(71, 73, 75, 77), "snow")
         .when(F.col("weather_code").isin(80, 81, 82), "showers")
         .when(F.col("weather_code").isin(85, 86), "snow_showers")
         .when(F.col("weather_code").isin(95, 96, 99), "thunderstorm")
         .otherwise("other").alias("weather_group"),
        F.when(F.col("apparent_temperature_c").isNull(), "unknown")
         .when(F.col("apparent_temperature_c") < 0, "frost")
         .when(F.col("apparent_temperature_c") < 10, "cold")
         .when(F.col("apparent_temperature_c") < 18, "cool")
         .when(F.col("apparent_temperature_c") < 25, "comfortable")
         .when(F.col("apparent_temperature_c") < 30, "warm")
         .otherwise("hot").alias("feels_like_band"),
        F.when(F.col("wind_speed_kmh").isNull(), "unknown")
         .when(F.col("wind_speed_kmh") < 1, "calm")
         .when(F.col("wind_speed_kmh") < 6, "light_air")
         .when(F.col("wind_speed_kmh") < 12, "light_breeze")
         .when(F.col("wind_speed_kmh") < 20, "gentle_breeze")
         .when(F.col("wind_speed_kmh") < 29, "moderate_breeze")
         .when(F.col("wind_speed_kmh") < 39, "fresh_breeze")
         .when(F.col("wind_speed_kmh") < 50, "strong_breeze")
         .otherwise("gale").alias("wind_band"),
        (F.coalesce(F.col("precipitation_mm"), F.lit(0.0)) > 0.0).alias("is_precipitation"),
        F.col("ingestion_ts").alias("updated_at"),
    )

    enriched.createOrReplaceTempView("ods_src")
    spark.sql(
        f"""
        MERGE INTO {ODS_TABLE} AS t
        USING ods_src AS s
        ON t.city = s.city
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    print(f"[ods] upserted {enriched.count()} city rows into {ODS_TABLE}")


# ---------------------------------------------------------------------------
# dm: витрина - почасовая статистика по городам для BI/дашбордов
# ---------------------------------------------------------------------------
def run_dm(spark, args):
    if not _table_exists(spark, DDS_TABLE):
        raise RuntimeError(f"source table {DDS_TABLE} does not exist, run dds first")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.dm")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {DM_TABLE} (
            city                        STRING    NOT NULL,
            stat_hour                   TIMESTAMP NOT NULL,
            avg_temperature_c           DOUBLE,
            min_temperature_c           DOUBLE,
            max_temperature_c           DOUBLE,
            avg_apparent_temperature_c  DOUBLE,
            avg_relative_humidity_pct   DOUBLE,
            avg_wind_speed_kmh          DOUBLE,
            max_wind_speed_kmh          DOUBLE,
            total_precipitation_mm      DOUBLE,
            observation_count           INT,
            updated_at                  TIMESTAMP
        ) USING iceberg
        """
    )

    # Пересчитываем последние 24 часа: если API опоздал с наблюдением,
    # часовая агрегация всё равно будет досчитана при следующем запуске.
    run_ts = F.lit(args.run_ts).cast("timestamp")
    dds = spark.table(DDS_TABLE).filter(
        F.col("observed_at") >= run_ts - F.expr("INTERVAL 24 HOURS")
    )

    hourly = (
        dds.groupBy("city", F.date_trunc("hour", F.col("observed_at")).alias("stat_hour"))
        .agg(
            F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
            F.round(F.min("temperature_c"), 2).alias("min_temperature_c"),
            F.round(F.max("temperature_c"), 2).alias("max_temperature_c"),
            F.round(F.avg("apparent_temperature_c"), 2).alias("avg_apparent_temperature_c"),
            F.round(F.avg("relative_humidity_pct"), 1).alias("avg_relative_humidity_pct"),
            F.round(F.avg("wind_speed_kmh"), 2).alias("avg_wind_speed_kmh"),
            F.round(F.max("wind_speed_kmh"), 2).alias("max_wind_speed_kmh"),
            F.round(F.sum("precipitation_mm"), 3).alias("total_precipitation_mm"),
            F.count("*").cast("int").alias("observation_count"),
            F.max("ingestion_ts").alias("updated_at"),
        )
    )

    hourly.createOrReplaceTempView("dm_src")
    spark.sql(
        f"""
        MERGE INTO {DM_TABLE} AS t
        USING dm_src AS s
        ON t.city = s.city AND t.stat_hour = s.stat_hour
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    print(f"[dm] upserted {hourly.count()} hourly rows into {DM_TABLE}")


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName(f"weather-etl-{args.layer}-{args.run_ts.replace(' ', 'T')}")
        .getOrCreate()
    )
    # Время в API и в таблицах - UTC; фиксируем сессию, чтобы to_timestamp
    # не зависел от таймзоны пода.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")

    print(f"[weather-etl] layer={args.layer} run_ts={args.run_ts}")
    if args.layer == "raw":
        run_raw(spark, args)
    elif args.layer == "dds":
        run_dds(spark, args)
    elif args.layer == "ods":
        run_ods(spark, args)
    elif args.layer == "dm":
        run_dm(spark, args)
    print(f"[weather-etl] layer={args.layer} finished")


if __name__ == "__main__":
    main()
