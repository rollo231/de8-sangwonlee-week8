"""과제 04 — git-sync 동작 확인용 테스트 DAG.

로컬 dags/ 폴더가 아니라 GitHub 레포에서 git-sync 로 받아온 파일이다.
BashOperator 하나만 쓰므로 AWS 키·API 키 없이 실행된다.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="hello_gitsync",
    description="git-sync 로 배포됐는지 확인하는 테스트 DAG",
    schedule=None,  # 수동 트리거만
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["gitsync", "q4", "week8"],
) as dag:
    say_hello = BashOperator(
        task_id="say_hello",
        bash_command='echo "hello from git-sync - $(date)" && echo "dag file: {{ dag.fileloc }}"',
    )
