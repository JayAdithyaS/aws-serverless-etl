# Automated Serverless ETL Data Pipeline on AWS

An event-driven Extract, Transform, Load (ETL) pipeline built on AWS using Amazon S3, Amazon EventBridge, AWS Lambda (Python/Boto3), and Amazon SNS. Uploading raw CSV files into an ingestion bucket automatically triggers data cleaning, schema validation, revenue calculation, JSON audit reporting, and email alerting.

## Architecture
`Raw CSV Upload ➔ Amazon S3 (Raw Bucket) ➔ Amazon EventBridge Rule ➔ AWS Lambda (Python ETL) ➔ Amazon S3 (Cleaned CSV + JSON Summary) & Amazon SNS Email Alert`

## AWS Services Used
- **Amazon S3:** Separate private ingestion (`raw`) and destination (`processed`) buckets with Block All Public Access enabled.
- **Amazon EventBridge:** Event-driven rule matching `Object Created` notifications from the raw S3 bucket.
- **AWS Lambda (Python):** Serverless compute executing CSV extraction, field standardization, invalid-record filtering, and line-item aggregation via `boto3`.
- **Amazon SNS:** Automated completion notifications publishing record counts and revenue totals to subscribed email endpoints.
- **AWS IAM & CloudWatch:** Least-privilege inline execution policy (`s3:GetObject`, `s3:PutObject`, `sns:Publish`) and execution logging.

## Transformation & Validation Rules
1. Trims whitespace and applies title-case formatting to customer names (`customer_name`).
2. Normalizes email addresses to lowercase and filters out records missing `@`.
3. Drops records with missing order/product identifiers or non-positive `quantity` / `unit_price`.
4. Computes `total_amount` (`quantity * unit_price`) and appends `processed_at_utc`.
5. Outputs standardized datasets to `cleaned/` and execution audit summaries to `summaries/`.
