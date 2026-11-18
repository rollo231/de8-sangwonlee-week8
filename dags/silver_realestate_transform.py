"""과제 02 — 부동산 실거래가 Silver (PySpark 정제 + UDF)

흐름:
  wait_bronze (ExternalTaskSensor: 같은 달의 bronze_realestate_collect DAG run 성공 대기)
    → spark_silver_transform (BashOperator + spark-submit → scripts/q2/silver_spark.py)

bronze 와 schedule·start_date·end_date 를 똑같이 두어 logical date 가 1:1 로 맞물리게 한다.
(2024-01 silver run 은 2024-01 bronze run 을 기다린다)
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

SPARK_SCRIPT = "/opt/airflow/scripts/q2/silver_spark.py"

with DAG(
    dag_id="silver_realestate_transform",
    description="bronze 원본 XML → PySpark 정제 + UDF → S3 silver (parquet, snappy)",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 3, 31),
    catchup=True,
    max_active_runs=1,  # 한 번에 한 달씩 → Spark UI 포트(4040)와 출력이 겹치지 않는다
    default_args={"owner": "sangwonlee", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["realestate", "silver", "q2"],
) as dag:
    wait_bronze = ExternalTaskSensor(
        task_id="wait_bronze",
        external_dag_id="bronze_realestate_collect",
        external_task_id=None,  # 특정 task 가 아니라 DAG run 전체의 성공을 기다린다
        allowed_states=["success"],
        failed_states=["failed"],  # bronze 가 실패하면 기다리지 않고 바로 실패
        mode="reschedule",  # 기다리는 동안 worker 슬롯을 점유하지 않는다
        poke_interval=30,
        timeout=60 * 60,
    )

    spark_silver_transform = BashOperator(
        task_id="spark_silver_transform",
        bash_command=(
            "spark-submit"
            " --name silver_realestate_transform"
            " --master 'local[*]'"
            " --conf spark.hadoop.fs.s3a.endpoint=s3.${AWS_DEFAULT_REGION}.amazonaws.com"
            " --conf spark.ui.showConsoleProgress=false"
            f" {SPARK_SCRIPT}"
            " --bucket ${REALESTATE_BUCKET}"
            " --yyyymm {{ data_interval_start.strftime('%Y%m') }}"
        ),
    )

    wait_bronze >> spark_silver_transform
