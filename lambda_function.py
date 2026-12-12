import csv
import io
import json
import os
import urllib.parse
from datetime import datetime, timezone
import boto3

s3 = boto3.client("s3")
sns = boto3.client("sns")

DEST_BUCKET = os.environ["DEST_BUCKET"]
SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]


def lambda_handler(event, context):
    # Support both Amazon EventBridge S3 events and direct S3 notifications
    if "detail" in event:
        source_bucket = event["detail"]["bucket"]["name"]
        raw_key = event["detail"]["object"]["key"]
    else:
        source_bucket = event["Records"][0]["s3"]["bucket"]["name"]
        raw_key = event["Records"][0]["s3"]["object"]["key"]

    object_key = urllib.parse.unquote_plus(raw_key, encoding="utf-8")

    # 1. EXTRACT: Read raw CSV from ingestion bucket
    response = s3.get_object(Bucket=source_bucket, Key=object_key)
    raw_text = response["Body"].read().decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(raw_text))

    cleaned_rows = []
    total_rows = 0
    dropped_rows = 0
    total_revenue = 0.0
    processed_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    # 2. TRANSFORM: Clean, standardize, and validate records
    for row in reader:
        total_rows += 1
        order_id = (row.get("order_id") or "").strip()
        customer = (row.get("customer_name") or "").strip().title()
        email = (row.get("email") or "").strip().lower()
        product = (row.get("product") or "").strip()

        try:
            quantity = int((row.get("quantity") or "0").strip())
            unit_price = float((row.get("unit_price") or "0").strip())
        except ValueError:
            dropped_rows += 1
            continue

        if not order_id or not product or "@" not in email or quantity <= 0 or unit_price <= 0:
            dropped_rows += 1
            continue

        line_total = round(quantity * unit_price, 2)
        total_revenue = round(total_revenue + line_total, 2)

        cleaned_rows.append({
            "order_id": order_id,
            "customer_name": customer,
            "email": email,
            "product": product,
            "quantity": quantity,
            "unit_price": f"{unit_price:.2f}",
            "total_amount": f"{line_total:.2f}",
            "processed_at_utc": processed_at
        })

    # 3. LOAD: Write clean CSV and JSON audit summary to destination bucket
    base_name = os.path.basename(object_key)
    clean_key = f"cleaned/clean_{base_name}"
    summary_key = f"summaries/summary_{os.path.splitext(base_name)[0]}.json"

    output_buffer = io.StringIO()
    fieldnames = [
        "order_id", "customer_name", "email", "product",
        "quantity", "unit_price", "total_amount", "processed_at_utc"
    ]
    writer = csv.DictWriter(output_buffer, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(cleaned_rows)

    s3.put_object(
        Bucket=DEST_BUCKET,
        Key=clean_key,
        Body=output_buffer.getvalue().encode("utf-8"),
        ContentType="text/csv"
    )

    summary = {
        "source_file": f"s3://{source_bucket}/{object_key}",
        "destination_file": f"s3://{DEST_BUCKET}/{clean_key}",
        "total_raw_records": total_rows,
        "valid_records_loaded": len(cleaned_rows),
        "dropped_invalid_records": dropped_rows,
        "total_clean_revenue": total_revenue,
        "processed_at_utc": processed_at
    }

    s3.put_object(
        Bucket=DEST_BUCKET,
        Key=summary_key,
        Body=json.dumps(summary, indent=2).encode("utf-8"),
        ContentType="application/json"
    )

    # 4. ALERT: Publish completion report via Amazon SNS
    alert_message = (
        f"ETL Pipeline Execution Completed\n"
        f"--------------------------------\n"
        f"Source File: s3://{source_bucket}/{object_key}\n"
        f"Clean Output: s3://{DEST_BUCKET}/{clean_key}\n"
        f"Audit Summary: s3://{DEST_BUCKET}/{summary_key}\n\n"
        f"Records Processed: {total_rows}\n"
        f"Valid Records Saved: {len(cleaned_rows)}\n"
        f"Invalid Rows Dropped: {dropped_rows}\n"
        f"Total Valid Revenue: ${total_revenue:,.2f}\n"
        f"Timestamp (UTC): {processed_at}"
    )

    sns.publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject=f"ETL Success: {base_name} ({len(cleaned_rows)}/{total_rows} valid rows)",
        Message=alert_message
    )

    return {
        "statusCode": 200,
        "body": json.dumps(summary)
    }