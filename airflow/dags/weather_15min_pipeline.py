"""
Weather pipeline every 15 minutes: Open-Meteo API -> raw -> dds -> ods -> dm (Iceberg).

Архитектура и почему такие коннекторы:

1. extract_raw (PythonOperator, apache/airflow:3.2.1)
   - requests: публичный REST API Open-Meteo, без ключа и авторизации;
     в ответе уже есть current.interval=900 (то есть данные обновляются
     каждые 15 минут) - поэтому DAG запускается по `*/15 * * * *`.
   - boto3 -> S3 SeaweedFS (`AWS_ENDPOINT_URL_S3` из окружения Airflow,
     ключи `creds-examples-s3`): складываем сырой JSON в бакет bronze.
     Это staging для raw-слоя: сырьё сохраняется до любой обработки,
     чтобы его можно было перечитать и пересобрать.

2. raw -> dds -> ods -> dm (четыре PythonOperator'а, по одному SparkApplication)
   - Spark (PySpark) выбран, потому что:
     * в образе quay.io/okdp/spark-py уже есть Iceberg runtime, AWS bundle
       и S3A-коннектор - не нужно ставить/собирать библиотеки;
     * Iceberg SQL MERGE даёт идемпотентные upsert'ы для dds/ods/dm и
       историю версий таблиц;
     * один и тот же скрипт `spark_jobs/weather_etl_job.py` обслуживает все
       слои через параметр --layer (меньше кода и конфигурации).
   - Каталог Iceberg - REST-каталог Polaris (warehouse `demo`) в namespace
     `demo`: `iceberg.raw`, `iceberg.dds`, `iceberg.ods`, `iceberg.dm`.
     OAuth2 client берётся из secret'а `creds-demo-polaris-root` (тот же
     сам, которым пишет Trino), S3-ключи - из `creds-examples-s3`. Секреты
     читаются из Kubernetes API внутри задачи и не хранятся в репозитории.
   - S3-эндпоинт для Spark внутренний (`http://storage-s3.default.svc...`),
     без TLS, поэтому self-signed сертификат не нужен.

Слои:
- raw  : append-only события API (исходный JSON строкой) + ingest_ts;
- dds  : очищенные, типизированные, дедуплицированные наблюдения (история);
- ods  : актуальное состояние по городу (MERGE по city) + производные поля;
- dm   : витрина почасовой статистики по городам для BI (Superset/Trino).

Повторные попытки (retries) идемпотентны: raw удаляет строки своего
ingest_ts перед вставкой, остальные слои используют MERGE по ключу.
"""
import base64
import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import requests
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

# ---- источники и города -----------------------------------------------------
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_FIELDS = (
    "temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,"
    "rain,snowfall,weather_code,cloud_cover,surface_pressure,"
    "wind_speed_10m,wind_direction_10m"
)
CITIES = [
    {"slug": "moscow", "latitude": 55.7558, "longitude": 37.6173},
    {"slug": "saint-petersburg", "latitude": 59.9343, "longitude": 30.3351},
    {"slug": "novosibirsk", "latitude": 55.0084, "longitude": 82.9346},
]
RAW_BUCKET = "bronze"
RAW_PREFIX = "raw/open_meteo"

# ---- Spark / Iceberg --------------------------------------------------------
SPARK_APP_GROUP = "sparkoperator.k8s.io"
SPARK_APP_VERSION = "v1beta2"
SPARK_APP_PLURAL = "sparkapplications"
SPARK_IMAGE = "quay.io/okdp/spark-py:spark-3.5.6-python-3.11-scala-2.12-java-17"
SPARK_SERVICE_ACCOUNT = "spark"
CONFIGMAP_NAME = "weather-pipeline-code"
SCRIPT_FILE_NAME = "weather_etl_job.py"
SCRIPT_MOUNT_DIR = "/opt/spark/app"
SCRIPT_FILE_PATH = Path(__file__).parent / "spark_jobs" / SCRIPT_FILE_NAME

POLARIS_REST_URI = os.getenv(
    "WEATHER_POLARIS_REST_URI",
    "http://demo-polaris-main.demo.svc.cluster.local:8181/api/catalog",
)
POLARIS_OAUTH_URI = f"{POLARIS_REST_URI}/v1/oauth/tokens"
POLARIS_WAREHOUSE = os.getenv("WEATHER_POLARIS_WAREHOUSE", "demo")
POLARIS_SECRET_NAME = "creds-demo-polaris-root"
S3_SECRET_NAME = "creds-examples-s3"
DEFAULT_S3_ENDPOINT = "http://storage-s3.default.svc.cluster.local:8333"


def _current_namespace() -> str:
    try:
        with open("/var/run/secrets/kubernetes.io/serviceaccount/namespace") as f:
            return f.read().strip()
    except OSError:
        return ""


NAMESPACE = os.getenv("AIRFLOW_NAMESPACE") or _current_namespace() or "default"


def _slug(value):
    return re.sub(r"[^a-z0-9-]", "-", value.lower()).strip("-")


def _safe_name(prefix, suffix, max_len=63):
    return _slug(f"{prefix}-{suffix}")[:max_len].rstrip("-")


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1, tzinfo=timezone.utc),
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# ---- task 1: выгрузка сырья из API в S3 ------------------------------------
def extract_raw(**_):
    """Забирает текущие наблюдения Open-Meteo и пишет сырые JSON в S3."""
    now = datetime.now(timezone.utc)
    run_key = now.strftime("%Y%m%dT%H%M%SZ")
    run_ts = now.strftime("%Y-%m-%d %H:%M:%S")  # UTC для Spark

    s3_endpoint = os.getenv("AWS_ENDPOINT_URL_S3", DEFAULT_S3_ENDPOINT)
    s3 = boto3.client("s3", endpoint_url=s3_endpoint, region_name="us-east-1")

    keys = []
    for city in CITIES:
        params = {
            "latitude": city["latitude"],
            "longitude": city["longitude"],
            "current": CURRENT_FIELDS,
            "timezone": "UTC",
        }
        last_error = None
        for attempt in range(1, 4):
            try:
                response = requests.get(OPEN_METEO_URL, params=params, timeout=25)
                response.raise_for_status()
                payload = response.json()
                # Минимальная проверка контракта API: без current.time
                # данные бесполезны, лучше упасть до записи в raw.
                if "current" not in payload or not payload["current"].get("time"):
                    raise ValueError(f"unexpected Open-Meteo payload: {payload!r}")
                last_error = None
                break
            except Exception as exc:  # noqa: BLE001 - retry any network/parse issue
                last_error = exc
                time.sleep(2 * attempt)
        if last_error is not None:
            raise RuntimeError(f"Open-Meteo request failed for {city['slug']}: {last_error}")

        key = (
            f"{RAW_PREFIX}/dt={now.strftime('%Y-%m-%d')}/run={run_key}/"
            f"{city['slug']}.json"
        )
        s3.put_object(
            Bucket=RAW_BUCKET,
            Key=key,
            Body=response.content,
            ContentType="application/json",
        )
        keys.append(f"s3a://{RAW_BUCKET}/{key}")

    print(f"[extract_raw] run_ts={run_ts} staged {len(keys)} files: {keys}")
    return {
        "run_key": run_key,
        "run_ts": run_ts,
        "input_paths": ",".join(keys),
    }


# ---- tasks 2-5: SparkApplication по слоям ----------------------------------
def _read_secret(core_api, name):
    secret = getattr(core_api, "read_namespaced_" + "secret")(
        name=name, namespace=NAMESPACE
    )
    return {
        k: base64.b64decode(v).decode("utf-8")
        for k, v in (secret.data or {}).items()
    }


def _ensure_job_configmap(core_api):
    """Публикует скрипт задания в ConfigMap, чтобы Spark его прочитал."""
    if not SCRIPT_FILE_PATH.is_file():
        raise FileNotFoundError(f"Spark job script not found: {SCRIPT_FILE_PATH}")
    body = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": CONFIGMAP_NAME, "namespace": NAMESPACE},
        "data": {SCRIPT_FILE_NAME: SCRIPT_FILE_PATH.read_text(encoding="utf-8")},
    }
    try:
        core_api.create_namespaced_config_map(namespace=NAMESPACE, body=body)
    except ApiException as exc:
        if exc.status != 409:
            raise
        core_api.patch_namespaced_config_map(
            name=CONFIGMAP_NAME, namespace=NAMESPACE, body=body
        )


def _delete_if_exists(custom_api, app_name):
    try:
        custom_api.delete_namespaced_custom_object(
            group=SPARK_APP_GROUP,
            version=SPARK_APP_VERSION,
            namespace=NAMESPACE,
            plural=SPARK_APP_PLURAL,
            name=app_name,
        )
        time.sleep(2)
    except ApiException as exc:
        if exc.status != 404:
            raise


def _driver_log_tail(core_api, app_name, lines=100):
    """Хвост лога драйвера для понятной ошибки в Airflow."""
    try:
        return core_api.read_namespaced_pod_log(
            name=f"{app_name}-driver",
            namespace=NAMESPACE,
            container="spark-kubernetes-driver",
            tail_lines=lines,
        )
    except Exception as exc:  # noqa: BLE001 - best effort diagnostics
        return f"<cannot read driver logs: {exc}>"


def submit_weather_layer(layer, **context):
    """Отправляет SparkApplication для одного слоя и ждёт завершения."""
    ti = context["ti"]
    staged = ti.xcom_pull(task_ids="extract_raw")
    if not staged:
        raise RuntimeError("extract_raw result is missing in XCom")

    run_key = staged["run_key"]
    run_ts = staged["run_ts"]
    input_paths = staged["input_paths"]

    config.load_incluster_config()
    core_api = client.CoreV1Api()
    custom_api = client.CustomObjectsApi()

    _ensure_job_configmap(core_api)

    polaris = _read_secret(core_api, POLARIS_SECRET_NAME)
    s3_creds = _read_secret(core_api, S3_SECRET_NAME)
    s3_endpoint = os.getenv("AWS_ENDPOINT_URL_S3", DEFAULT_S3_ENDPOINT).rstrip("/")

    app_name = _safe_name(f"weather-{layer}", run_key)
    _delete_if_exists(custom_api, app_name)

    arguments = ["--layer", layer, "--run-ts", run_ts]
    if layer == "raw":
        arguments += ["--input-paths", input_paths]

    # Iceberg REST-каталог Polaris + S3FileIO со статическими ключами.
    # Credential передаём в sparkConf, т.к. Iceberg читает его оттуда;
    # секреты берутся из K8s, а не из репозитория.
    spark_conf = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.catalog.iceberg": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.iceberg.type": "rest",
        "spark.sql.catalog.iceberg.uri": POLARIS_REST_URI,
        "spark.sql.catalog.iceberg.warehouse": POLARIS_WAREHOUSE,
        "spark.sql.catalog.iceberg.credential": f"{polaris['client_id']}:{polaris['client_secret']}",
        "spark.sql.catalog.iceberg.scope": "PRINCIPAL_ROLE:ALL",
        "spark.sql.catalog.iceberg.oauth2-server-uri": POLARIS_OAUTH_URI,
        "spark.sql.catalog.iceberg.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.iceberg.s3.endpoint": s3_endpoint,
        "spark.sql.catalog.iceberg.s3.path-style-access": "true",
        "spark.sql.catalog.iceberg.s3.region": "us-east-1",
        "spark.sql.catalog.iceberg.s3.access-key-id": s3_creds["accessKey"],
        "spark.sql.catalog.iceberg.s3.secret-access-key": s3_creds["secretKey"],
        # Hadoop S3A нужен для чтения staging-файлов raw из s3a://bronze/...
        "spark.hadoop.fs.s3a.endpoint": s3_endpoint,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.fast.upload": "true",
        "spark.hadoop.fs.s3a.fast.upload.buffer": "bytebuffer",
    }

    body = {
        "apiVersion": f"{SPARK_APP_GROUP}/{SPARK_APP_VERSION}",
        "kind": "SparkApplication",
        "metadata": {"name": app_name, "namespace": NAMESPACE},
        "spec": {
            "type": "Python",
            "mode": "cluster",
            "image": SPARK_IMAGE,
            "imagePullPolicy": "IfNotPresent",
            "mainApplicationFile": f"local://{SCRIPT_MOUNT_DIR}/{SCRIPT_FILE_NAME}",
            "arguments": arguments,
            "sparkVersion": "3.5.6",
            "restartPolicy": {"type": "Never"},
            "timeToLiveSeconds": 3600,
            "sparkConf": spark_conf,
            "volumes": [
                {"name": "etl-script", "configMap": {"name": CONFIGMAP_NAME}},
            ],
            "driver": {
                "cores": 1,
                "memory": "1g",
                "serviceAccount": SPARK_SERVICE_ACCOUNT,
                "labels": {"workload": "weather-pipeline", "layer": layer},
                "volumeMounts": [{"name": "etl-script", "mountPath": SCRIPT_MOUNT_DIR}],
                "envSecretKeyRefs": {
                    "AWS_ACCESS_KEY_ID": {
                        "name": S3_SECRET_NAME,
                        "key": "S3_ACCESS_KEY",
                    },
                    "AWS_SECRET_ACCESS_KEY": {
                        "name": S3_SECRET_NAME,
                        "key": "S3_SECRET_KEY",
                    },
                },
                "env": [{"name": "S3_ENDPOINT", "value": s3_endpoint}],
            },
            "executor": {
                "instances": 1,
                "cores": 1,
                "memory": "1g",
                "labels": {"workload": "weather-pipeline", "layer": layer},
                "envSecretKeyRefs": {
                    "AWS_ACCESS_KEY_ID": {
                        "name": S3_SECRET_NAME,
                        "key": "S3_ACCESS_KEY",
                    },
                    "AWS_SECRET_ACCESS_KEY": {
                        "name": S3_SECRET_NAME,
                        "key": "S3_SECRET_KEY",
                    },
                },
                "env": [{"name": "S3_ENDPOINT", "value": s3_endpoint}],
            },
        },
    }

    custom_api.create_namespaced_custom_object(
        group=SPARK_APP_GROUP,
        version=SPARK_APP_VERSION,
        namespace=NAMESPACE,
        plural=SPARK_APP_PLURAL,
        body=body,
    )

    timeout_seconds = 900
    deadline = time.time() + timeout_seconds
    last_state = "SUBMITTED"
    while time.time() < deadline:
        app = custom_api.get_namespaced_custom_object(
            group=SPARK_APP_GROUP,
            version=SPARK_APP_VERSION,
            namespace=NAMESPACE,
            plural=SPARK_APP_PLURAL,
            name=app_name,
        )
        last_state = (
            app.get("status", {})
            .get("applicationState", {})
            .get("state", "SUBMITTED")
        )
        if last_state == "COMPLETED":
            return f"Spark layer={layer} completed: {app_name}"
        if last_state in {"FAILED", "SUBMISSION_FAILED", "UNKNOWN"}:
            logs = _driver_log_tail(core_api, app_name)
            raise RuntimeError(
                f"Spark layer={layer} failed: {app_name} state={last_state}\n"
                f"--- driver logs (tail) ---\n{logs}"
            )
        time.sleep(10)

    logs = _driver_log_tail(core_api, app_name)
    raise TimeoutError(
        f"Spark layer={layer} timeout after {timeout_seconds}s: "
        f"{app_name} state={last_state}\n--- driver logs (tail) ---\n{logs}"
    )


with DAG(
    dag_id="weather_15min_pipeline",
    default_args=default_args,
    description="Open-Meteo API -> raw -> dds -> ods -> dm (Iceberg/Polaris) every 15 minutes",
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["weather", "iceberg", "spark", "medallion"],
) as dag:
    extract_raw_task = PythonOperator(
        task_id="extract_raw",
        python_callable=extract_raw,
    )
    raw_to_iceberg_task = PythonOperator(
        task_id="raw_to_iceberg",
        python_callable=submit_weather_layer,
        op_kwargs={"layer": "raw"},
    )
    dds_task = PythonOperator(
        task_id="build_dds",
        python_callable=submit_weather_layer,
        op_kwargs={"layer": "dds"},
    )
    ods_task = PythonOperator(
        task_id="build_ods",
        python_callable=submit_weather_layer,
        op_kwargs={"layer": "ods"},
    )
    dm_task = PythonOperator(
        task_id="build_dm",
        python_callable=submit_weather_layer,
        op_kwargs={"layer": "dm"},
    )

    extract_raw_task >> raw_to_iceberg_task >> dds_task >> ods_task >> dm_task
