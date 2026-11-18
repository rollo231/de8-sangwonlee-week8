"""과제 01 — 부동산 실거래가 Bronze (API 수집)

국토교통부 아파트 매매 실거래가 API 를 6개 시군구에 대해 병렬로 호출하고,
응답 원본 XML 을 가공 없이 S3 bronze 영역에 저장한다.

  s3://{REALESTATE_BUCKET}/bronze/{yyyymm}/{LAWD_CD}.xml

흐름:
  collect_group (TaskGroup, collect_{LAWD_CD} 6개 병렬)
    → branch_after_collect (BranchPythonOperator)
        ├─ summary_done : 6개 시군구 모두 정상 응답(1건 이상) + S3 저장 완료
        └─ skip_upload  : 응답 0건 / XML 파싱 실패 / API 오류로 저장을 건너뛴 시군구가 있음

키와 버킷은 코드에 쓰지 않는다. docker-compose.yml 의 환경변수에서 읽는다.
  DATA_GO_KR_API_KEY, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, REALESTATE_BUCKET
"""

import os
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.utils.task_group import TaskGroup

COLLECTOR = "이상원"
API_URL = "https://apis.data.go.kr/1613000/RTMSDataSvcAptTrade/getRTMSDataSvcAptTrade"
NUM_OF_ROWS = 1000  # 2024-01~03 6개 구 중 최대 335건 → 한 페이지로 한 달치를 모두 받는다

# 수집 대상 시군구 (법정동코드 앞 5자리)
LAWD_CODES = {
    "11680": "강남구",
    "11650": "서초구",
    "11710": "송파구",
    "11440": "마포구",
    "11170": "용산구",
    "11200": "성동구",
}

# collect task 가 XCom 으로 돌려주는 상태값
UPLOADED = "uploaded"        # 정상 응답 + 1건 이상 → S3 저장
EMPTY = "empty"              # 정상 응답이지만 0건 → 저장 안 함
PARSE_ERROR = "parse_error"  # XML 파싱 실패 / API 오류 응답 / 건수 불일치 → 저장 안 함


def collect(lawd_cd: str, **context) -> dict:
    print(f"collector={COLLECTOR}, time={datetime.now()}, lawd={lawd_cd}")

    # @monthly 의 logical date(데이터 구간 시작) = 수집할 계약 연월
    deal_ymd = context["data_interval_start"].strftime("%Y%m")
    result = {"lawd_cd": lawd_cd, "sigungu": LAWD_CODES[lawd_cd], "deal_ymd": deal_ymd}

    resp = requests.get(
        API_URL,
        params={
            "serviceKey": os.environ["DATA_GO_KR_API_KEY"],
            "LAWD_CD": lawd_cd,
            "DEAL_YMD": deal_ymd,
            "numOfRows": NUM_OF_ROWS,
            "pageNo": 1,
        },
        timeout=60,
    )
    # 서버 쪽 일시 오류(5xx)는 예외로 올려 retries 로 다시 시도한다.
    # 인증 오류 등(4xx)은 본문이 오류 XML 이므로 아래 파싱 단계에서 분기한다.
    if resp.status_code >= 500:
        resp.raise_for_status()
    resp.encoding = "utf-8"
    raw_xml = resp.text

    # ── 응답 검증 ──
    try:
        root = ET.fromstring(raw_xml)
    except ET.ParseError as e:
        print(f"[{lawd_cd}] XML 파싱 실패: {e}")
        return {**result, "status": PARSE_ERROR, "count": 0}

    # 오류 응답은 루트가 <OpenAPI_ServiceResponse><cmmMsgHeader> 로 정상 응답(<response>)과 다르다
    if root.tag != "response" or root.findtext("header/resultCode") != "000":
        reason = root.findtext(".//errMsg") or root.findtext(".//resultMsg") or root.tag
        print(f"[{lawd_cd}] API 오류 응답 (HTTP {resp.status_code}): {reason}")
        return {**result, "status": PARSE_ERROR, "count": 0}

    count = len(root.findall("body/items/item"))
    total = int(root.findtext("body/totalCount") or 0)
    if count == 0:
        print(f"[{lawd_cd}] {deal_ymd} 응답 0건 → 저장하지 않음")
        return {**result, "status": EMPTY, "count": 0}
    if count != total:
        print(f"[{lawd_cd}] 건수 불일치 items={count} totalCount={total} → 저장하지 않음")
        return {**result, "status": PARSE_ERROR, "count": count}

    # ── 원본 XML 그대로 S3 bronze 에 저장 ──
    bucket = os.environ["REALESTATE_BUCKET"]
    key = f"bronze/{deal_ymd}/{lawd_cd}.xml"
    # aws_conn_id=None → boto3 기본 체인(환경변수 AWS_ACCESS_KEY_ID/SECRET)으로 인증
    S3Hook(aws_conn_id=None).load_string(
        string_data=raw_xml, key=key, bucket_name=bucket, replace=True
    )
    print(f"[{lawd_cd}] {LAWD_CODES[lawd_cd]} {deal_ymd}: {count}건 → s3://{bucket}/{key}")
    return {**result, "status": UPLOADED, "count": count, "s3_uri": f"s3://{bucket}/{key}"}


def choose_branch(**context) -> str:
    ti = context["ti"]
    results = ti.xcom_pull(task_ids=[f"collect_group.collect_{code}" for code in LAWD_CODES])

    print("=== 수집 결과 ===")
    for r in results:
        print(f"  {r['lawd_cd']} {r['sigungu']} {r['deal_ymd']}: {r['status']} ({r['count']}건)")

    not_uploaded = [r for r in results if r["status"] != UPLOADED]
    if not_uploaded:
        print(f"저장하지 않은 시군구 {len(not_uploaded)}개 → skip_upload")
        return "skip_upload"
    print(f"6개 시군구 모두 저장, 총 {sum(r['count'] for r in results)}건 → summary_done")
    return "summary_done"


with DAG(
    dag_id="bronze_realestate_collect",
    description="국토부 아파트 매매 실거래가 API → S3 bronze (원본 XML)",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1),
    # 수집 범위를 2024-01 ~ 2024-03 으로 고정 → 언제 실행해도 같은 3개 run 만 생긴다
    end_date=datetime(2024, 3, 31),
    catchup=True,
    max_active_runs=1,
    default_args={"owner": "sangwonlee", "retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["realestate", "bronze", "q1"],
) as dag:
    with TaskGroup(group_id="collect_group") as collect_group:
        for code in LAWD_CODES:
            PythonOperator(
                task_id=f"collect_{code}",
                python_callable=collect,
                op_kwargs={"lawd_cd": code},
            )

    branch = BranchPythonOperator(task_id="branch_after_collect", python_callable=choose_branch)
    skip_upload = EmptyOperator(task_id="skip_upload")
    summary_done = EmptyOperator(task_id="summary_done")

    collect_group >> branch >> [skip_upload, summary_done]
