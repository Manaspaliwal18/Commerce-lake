# AWS S3 + IAM & LocalStack Guide

Commerce Lake uses [`src/storage.py`](../../src/storage.py) (`boto3`) with a medallion bucket layout:

```text
s3://<S3_BUCKET>/
├── landing/
├── bronze/
├── silver/
└── gold/
```

## Option A: LocalStack (Zero AWS Cost)

1. Start Docker Compose with the `aws` profile:
   ```bash
   docker compose --profile aws up -d
   ```
2. Bootstrap the S3 bucket and verify read/write:
   ```bash
   python infra/aws/bootstrap_localstack.py
   ```
3. Set in `.env` (use `http://localstack:4566` for Airflow containers):
   ```env
   STORAGE_BACKEND=s3
   S3_BUCKET=commerce-lake-dev
   AWS_REGION=us-east-1
   AWS_ENDPOINT_URL=http://localstack:4566
   AWS_ACCESS_KEY_ID=test
   AWS_SECRET_ACCESS_KEY=test
   ```
4. Trigger `commercelake_dag` — the final `task_sync_s3` task uploads Bronze, Silver, and Gold Parquet outputs to LocalStack S3.

## Option B: Real AWS Account

1. Create an S3 bucket (enable default SSE-S3 encryption and block public access).
2. Optional: attach an S3 Lifecycle rule to transition older `bronze/` objects to Glacier or expire temporary runs.
3. Attach the least-privilege IAM policy in [`iam_pipeline_policy.json`](./iam_pipeline_policy.json) (replace `commerce-lake-dev` with your bucket name) to your IAM Role (EC2/ECS/MWAA) or dedicated IAM user.
4. Set in `.env` (leaving `AWS_ENDPOINT_URL` empty and preferring IAM roles / `aws configure` over static keys):
   ```env
   STORAGE_BACKEND=s3
   S3_BUCKET=<your-bucket-name>
   AWS_REGION=<your-region>
   AWS_ENDPOINT_URL=
   ```
