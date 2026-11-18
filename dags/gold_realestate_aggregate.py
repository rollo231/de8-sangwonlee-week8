"""과제 03 — 부동산 실거래가 Gold (집계 + PostgreSQL 적재)

흐름:
  wait_silver (ExternalTaskSensor: 같은 달의 silver_realestate_transform DAG run 성공 대기)
    → spark_gold_aggregate (BashOperator + spark-submit → scripts/q3/gold_spark_sql.py)
    → verify_row_counts   (PostgresHook 으로 5개 gold 테이블 row count > 0 확인)

silver 와 schedule·start_date·end_date 를 똑같이 두어 logical date 가 1:1 로 맞물리게 한다.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.external_task import ExternalTaskSensor

SPARK_SCRIPT = "/opt/airflow/scripts/q3/gold_spark_sql.py"
DW_CONN_ID = "realestate_dw"  # docker-compose.yml 의 AIRFLOW_CONN_REALESTATE_DW
GOLD_TABLES = [
    "gold_realestate_district_avg",
    "gold_realestate_top10",
    "gold_realestate_size_dist",
    "gold_realestate_age_avg",
    "gold_realestate_mom_change",
]


def verify_row_counts():
    hook = PostgresHook(postgres_conn_id=DW_CONN_ID)
    empty = []
    for table in GOLD_TABLES:
        count = hook.get_first(f"SELECT COUNT(*) FROM {table}")[0]
        print(f"{table}: {count} rows")
        if count == 0:
            empty.append(table)
    if empty:
        raise ValueError(f"row count = 0 인 gold 테이블: {empty}")
    print(f"gold 테이블 {len(GOLD_TABLES)}개 모두 row count > 0")


with DAG(
    dag_id="gold_realestate_aggregate",
    description="silver parquet → Spark SQL 5종 집계 → PostgreSQL gold 테이블 5개",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 3, 31),
    catchup=True,
    max_active_runs=1,  # 월 순서대로 → 마지막(2024-03) run 결과가 최종 테이블
    default_args={"owner": "sangwonlee", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["realestate", "gold", "q3"],
) as dag:
    wait_silver = ExternalTaskSensor(
        task_id="wait_silver",
        external_dag_id="silver_realestate_transform",
        external_task_id=None,
        allowed_states=["success"],
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 60,
    )

    spark_gold_aggregate = BashOperator(
        task_id="spark_gold_aggregate",
        bash_command=(
            "spark-submit"
            " --name gold_realestate_aggregate"
            " --master 'local[*]'"
            " --conf spark.hadoop.fs.s3a.endpoint=s3.${AWS_DEFAULT_REGION}.amazonaws.com"
            " --conf spark.ui.showConsoleProgress=false"
            f" {SPARK_SCRIPT}"
            " --bucket ${REALESTATE_BUCKET}"
            " --yyyymm {{ data_interval_start.strftime('%Y%m') }}"
        ),
    )

    verify = PythonOperator(task_id="verify_row_counts", python_callable=verify_row_counts)

    wait_silver >> spark_gold_aggregate >> verify
