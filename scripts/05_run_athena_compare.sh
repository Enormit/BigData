#!/bin/bash
# ==============================================================================
# SCRIPT 05: TỰ ĐỘNG CHẠY CÁC SAVED QUERIES SO SÁNH BEFORE (CSV) VS AFTER (PARQUET)
# Cách dùng:
#   ./scripts/05_run_athena_compare.sh           # Chạy tất cả Saved Queries
#   ./scripts/05_run_athena_compare.sh 05        # Chỉ chạy các query bắt đầu bằng "05" (vd: 05A, 05B)
#   ./scripts/05_run_athena_compare.sh 03B       # Chỉ chạy query bắt đầu bằng "03B"
# ==============================================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
TF_DIR="$PROJECT_ROOT/terraform"
OUT_DIR="$PROJECT_ROOT/evidence/compare"
FILTER_PREFIX="${1:-}"

mkdir -p "$OUT_DIR"

cd "$TF_DIR"
GLUE_DB=$(terraform output -raw glue_database_name 2>/dev/null || echo "ecom_bigdata_dev_db")
ATHENA_WG=$(terraform output -raw athena_workgroup 2>/dev/null || echo "ecom-bigdata_dev_wg")
AWS_REGION=$(terraform output -raw aws_region 2>/dev/null || echo "ap-southeast-1")

echo "================================================================================"
echo "TỰ ĐỘNG CHẠY ATHENA SAVED QUERIES"
echo " - Region:    $AWS_REGION"
echo " - Database:  $GLUE_DB"
echo " - Workgroup: $ATHENA_WG"
[ -n "$FILTER_PREFIX" ] && echo " - Bộ lọc:    Name bắt đầu bằng '$FILTER_PREFIX'"
echo "================================================================================"

python3 - "$AWS_REGION" "$GLUE_DB" "$ATHENA_WG" "$OUT_DIR" "$FILTER_PREFIX" <<'EOF'
import sys
import time
import json
import boto3

region, db, wg, out_dir, prefix = sys.argv[1:6]
athena = boto3.client("athena", region_name=region)

# Lấy toàn bộ Saved Queries trong Workgroup từ AWS Athena
query_ids = []
paginator = athena.get_paginator("list_named_queries")
for page in paginator.paginate(WorkGroup=wg):
    query_ids.extend(page.get("NamedQueryIds", []))

if not query_ids:
    print("Không tìm thấy Saved Query nào trong Workgroup:", wg)
    sys.exit(1)

named_queries = []
for i in range(0, len(query_ids), 50):
    resp = athena.batch_get_named_query(NamedQueryIds=query_ids[i:i+50])
    named_queries.extend(resp.get("NamedQueries", []))

named_queries.sort(key=lambda q: q["Name"])
if prefix:
    named_queries = [q for q in named_queries if q["Name"].startswith(prefix)]

if not named_queries:
    print(f"Không có Saved Query nào khớp với tiền tố '{prefix}'.")
    sys.exit(1)

results = {}
print(f"{'QUERY NAME':<42} {'STATE':<10} {'TIME (s)':>10} {'SCANNED (MB)':>14}")
print("-" * 80)

for nq in named_queries:
    name = nq["Name"]
    sql = nq["QueryString"]
    q_db = nq.get("Database") or db

    resp = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": q_db},
        WorkGroup=wg,
    )
    qid = resp["QueryExecutionId"]

    while True:
        st = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = st["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)

    stats = st.get("Statistics", {})
    engine_ms = stats.get("EngineExecutionTimeInMillis", 0)
    scanned_bytes = stats.get("DataScannedInBytes", 0)
    scanned_mb = scanned_bytes / (1024 * 1024)

    rows = []
    if state == "SUCCEEDED":
        try:
            res = athena.get_query_results(QueryExecutionId=qid, MaxResults=25)
            rows = [[c.get("VarCharValue", "") for c in r["Data"]] for r in res["ResultSet"]["Rows"]]
        except Exception:
            rows = []

    print(f"{name:<42} {state:<10} {engine_ms/1000:>10.2f} {scanned_mb:>14.2f}")
    if state != "SUCCEEDED":
        print(f"  -> Lỗi: {st['Status'].get('StateChangeReason', '')}")

    results[name] = {
        "state": state,
        "query_execution_id": qid,
        "engine_ms": engine_ms,
        "total_ms": stats.get("TotalExecutionTimeInMillis", 0),
        "scanned_bytes": scanned_bytes,
        "scanned_mb": round(scanned_mb, 2),
        "rows": rows,
    }

out_file = f"{out_dir}/athena_saved_queries_run.json"
with open(out_file, "w", encoding="utf-8") as f:
    json.dump(results, f, indent=2, ensure_ascii=False)

print("-" * 80)
print(f"Đã lưu kết quả chi tiết vào: {out_file}")
EOF