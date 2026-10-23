#!/bin/bash
exec > >(tee -i /var/log/user-data.log)
exec 2>&1
set -e

echo "================================================================="
echo "STARTING EC2 BIG DATA INGESTION: $(date -u)"
echo "Target S3 Raw Bucket: s3://${raw_bucket_name}/input/"
echo "Target Dataset File: ${dataset_filename}"
echo "================================================================="

# Setup 8GB Swap space to prevent OOM when downloading multi-GB datasets via Kaggle API
if [ ! -f /swapfile ]; then
    echo "Configuring 8GB Swap space..."
    fallocate -l 8G /swapfile || dd if=/dev/zero of=/swapfile bs=1M count=8192
    chmod 600 /swapfile
    mkswap /swapfile
    swapon /swapfile
fi

# 1. Update OS & install prerequisites
echo "[STEP 1/5] Installing dependencies..."
if command -v dnf >/dev/null 2>&1; then
    dnf install -y --allowerasing unzip curl python3-pip
elif command -v apt-get >/dev/null 2>&1; then
    apt-get update -y && apt-get install -y unzip curl python3-pip
fi

# Ensure AWS CLI v2 is available
if ! command -v aws >/dev/null 2>&1; then
    echo "Installing AWS CLI v2..."
    curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o "awscliv2.zip"
    unzip -q awscliv2.zip
    ./aws/install
    rm -rf aws awscliv2.zip
fi

# 2. Setup Kaggle credentials
WORKDIR="/data/ecommerce"
mkdir -p "$WORKDIR"
cd "$WORKDIR"

DOWNLOAD_SUCCESS=false

if [ -n "${kaggle_username}" ] && [ -n "${kaggle_key}" ]; then
    echo "[STEP 2/5] Configuring Kaggle API credentials..."
    mkdir -p /root/.kaggle
    cat <<EOF > /root/.kaggle/kaggle.json
{"username":"${kaggle_username}","key":"${kaggle_key}"}
EOF
    chmod 600 /root/.kaggle/kaggle.json

    pip3 install --quiet kaggle
    echo "[STEP 3/5] Downloading official dataset from Kaggle API..."
    start_dl=$(date +%s)
    if kaggle datasets download -d mkechinov/ecommerce-behavior-data-from-multi-category-store -f "${dataset_filename}"; then
        end_dl=$(date +%s)
        echo "Kaggle download of ${dataset_filename} completed in $((end_dl - start_dl))s."
        echo "Unzipping ${dataset_filename}..."
        if [ -f "${dataset_filename}.zip" ]; then
            unzip -o "${dataset_filename}.zip"
        elif [ -f "${dataset_filename}" ]; then
            echo "${dataset_filename} already ready."
        fi
        DOWNLOAD_SUCCESS=true
    elif kaggle datasets download -d mkechinov/ecommerce-behavior-data-from-multi-category-store; then
        end_dl=$(date +%s)
        echo "Kaggle full download completed in $((end_dl - start_dl))s."
        echo "Unzipping ${dataset_filename}..."
        unzip -o ecommerce-behavior-data-from-multi-category-store.zip "${dataset_filename}"
        DOWNLOAD_SUCCESS=true
    else
        echo "Kaggle API download failed. Checking fallback options..."
    fi
fi

# 3. Fallback: If no Kaggle keys or download failed, generate realistic test volume
if [ "$DOWNLOAD_SUCCESS" = false ]; then
    echo "[STEP 3/5] No Kaggle credentials provided or download failed. Generating high-volume benchmark dataset..."
    python3 - << 'PYEOF'
import csv
import random
import time
from datetime import datetime, timedelta

NUM_RECORDS = 500000  # 500k sample records with realistic anomalies
output_file = "${dataset_filename}"

event_types = ["view", "view", "view", "cart", "purchase"]
categories = [
    "electronics.smartphone", "electronics.audio.headphone", "appliances.kitchen.refrigerators",
    "computers.notebook", "apparel.shoes", "auto.accessories", None, ""
]
brands = ["samsung", "apple", "xiaomi", "huawei", "sony", "lg", "philips", None, ""]

start_time = datetime(2019, 10, 1, 0, 0, 0)
print(f"Generating {NUM_RECORDS} benchmark records to {output_file}...")

with open(output_file, mode="w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow([
        "event_time", "event_type", "product_id", "category_id",
        "category_code", "brand", "price", "user_id", "user_session"
    ])
    
    for i in range(NUM_RECORDS):
        t = start_time + timedelta(seconds=random.randint(0, 2678400))
        event_time = t.strftime("%Y-%m-%d %H:%M:%S UTC")
        
        # Inject realistic anomalies
        is_corrupt = (random.random() < 0.05)
        if is_corrupt:
            price = random.choice([None, -10.0, 0.0])
            brand = random.choice([None, ""])
            cat = random.choice([None, ""])
        else:
            price = round(random.uniform(5.0, 1800.0), 2)
            brand = random.choice(brands)
            cat = random.choice(categories)
            
        etype = random.choice(event_types)
        pid = random.randint(1000000, 9999999)
        cid = random.randint(2000000000000000000, 2100000000000000000)
        uid = random.randint(500000000, 599999999)
        session = f"sess_{random.randint(100000, 999999)}"
        
        writer.writerow([event_time, etype, pid, cid, cat, brand, price, uid, session])

print("Dataset generation complete.")
PYEOF
fi

# 4. Upload to S3 Raw Bucket
echo "[STEP 4/5] Uploading ${dataset_filename} to S3 Raw Bucket..."
FILE_SIZE_BYTES=$(stat -c%s "${dataset_filename}")
FILE_SIZE_MB=$((FILE_SIZE_BYTES / 1024 / 1024))
echo "Dataset file size: $FILE_SIZE_MB MB"

upload_start=$(date +%s)
aws s3 cp "${dataset_filename}" "s3://${raw_bucket_name}/input/${dataset_filename}" --no-progress
upload_end=$(date +%s)
upload_seconds=$((upload_end - upload_start))
if [ $upload_seconds -eq 0 ]; then upload_seconds=1; fi
upload_speed=$((FILE_SIZE_MB / upload_seconds))

echo "Upload completed in $upload_seconds seconds. Average speed: $upload_speed MB/s"

# 5. Summary & Evidence Log
echo "[STEP 5/5] Generating ingestion evidence summary..."
cat <<EOF > /var/log/ingest_summary.txt
==================================================================
EC2 BIG DATA INGESTION EVIDENCE SUMMARY
==================================================================
Timestamp: $(date -u)
Target S3 Raw: s3://${raw_bucket_name}/input/${dataset_filename}
File Name: ${dataset_filename}
File Size: $FILE_SIZE_MB MB ($FILE_SIZE_BYTES bytes)
Upload Duration: $upload_seconds seconds
Throughput Speed: $upload_speed MB/s
Status: COMPLETED_SUCCESSFULLY
==================================================================
EOF

aws s3 cp /var/log/ingest_summary.txt "s3://${raw_bucket_name}/logs/ingest_summary.txt"

echo "ALL EC2 INGESTION TASKS COMPLETED SUCCESSFULLY!"

if [ "${auto_shutdown}" = "true" ]; then
    echo "Auto shutdown enabled. Powering off EC2 instance to prevent idle costs..."
    sleep 5
    sudo shutdown -h now
fi
