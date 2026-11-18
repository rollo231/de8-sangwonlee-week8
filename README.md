# de8-sangwonlee-week8

메타코드 데이터 엔지니어링 8기 8주차 과제 04 — Airflow on Kubernetes git-sync 대상 레포.

- `dags/` : Helm 차트 `dags.gitSync.subPath` 로 지정한 DAG 폴더
  - `bronze_realestate_collect.py`, `silver_realestate_transform.py`, `gold_realestate_aggregate.py` : 과제 01~03 DAG (제출본과 동일 파일)
  - `hello_gitsync.py` : git-sync 동작 확인용 BashOperator DAG
- AWS 키·data.go.kr API 키는 이 레포에 없다. DAG 는 실행 시점에 환경변수로만 읽는다.
