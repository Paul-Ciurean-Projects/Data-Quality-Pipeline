# AWS DataGuard

**An event-driven data quality pipeline on AWS, built with AWS CDK and TypeScript.**

A successful data pipeline does not necessarily produce trustworthy data. Infrastructure can remain healthy, ingestion can succeed, and ETL jobs can complete while incorrect data silently reaches downstream consumers.

DataGuard demonstrates how schema normalisation, data quality enforcement and event-driven notifications can help prevent defective data from reaching an analytical dataset.

The project uses a fully synthetic vehicle-auction dataset and was implemented, investigated and validated through both the AWS Management Console and AWS CDK.

## Architecture

```mermaid
flowchart LR
    P[Python Producer] --> K[Kinesis Data Streams]
    K --> F[Amazon Data Firehose]
    F --> R[Raw S3 JSON]

    R --> E[AWS Glue ETL]
    R --> G[Glue Crawler]
    G --> D[Glue Data Catalog]
    D -. Schema metadata .-> E

    E --> V{Data Quality Gate}
    V -->|Passed| C[Curated S3 Parquet]
    C --> A[Amazon Athena]

    V -->|Failed| B[Amazon EventBridge]
    B --> S[Amazon SNS]

    R -. Manual isolation .-> Q[Quarantine S3]
```

The pipeline separates ingestion, transformation, validation, publication and operational notification.

Defective datasets are rejected before the curated write begins. Operators can investigate and manually quarantine problematic input before reprocessing.

## AWS services

| Service | Responsibility |
|---|---|
| Amazon Kinesis Data Streams | Streaming ingestion of auction transactions |
| Amazon Data Firehose | Buffered delivery to Amazon S3 |
| Amazon S3 | Raw, curated, quarantined and supporting data |
| AWS Glue Crawler | Raw schema discovery and partition registration |
| AWS Glue Data Catalog | Dataset metadata |
| AWS Glue ETL | Schema normalisation and Parquet conversion |
| AWS Glue Data Quality | DQDL-based validation and publication gate |
| Amazon Athena | Analytical queries and data reconciliation |
| Amazon EventBridge | Routing data quality failure events |
| Amazon SNS | Operational notifications |
| Amazon CloudWatch | Logs, metrics and operational visibility |
| AWS IAM | Service permissions and access control |
| AWS CDK | Infrastructure as code using TypeScript |

## Key engineering findings

The project deliberately explores the difference between infrastructure reliability and data reliability.

### 1. Valid JSON does not always mean valid ingestion

During the initial console implementation, a multiline JSON record was delivered to a dataset expecting newline-delimited JSON.

The ingestion services reported successful delivery, but Athena returned an unexpected record count and subsequently encountered a deserialisation error.

| Metric | Result |
|---|---:|
| Expected transactions | 501 |
| Initial Athena count | 513 |
| Transactions after correction | 501 |

The incompatible source object was isolated, and the transaction was replayed using compact JSON.

This demonstrated that successful delivery does not guarantee compatibility with downstream readers.

### 2. Successful ETL can silently corrupt financial data

The synthetic dataset contains both integer and floating-point representations of vehicle sale prices.

During the original implementation, Glue successfully completed a transformation that produced nine null sale prices.

| Metric | Result |
|---|---:|
| Input transactions | 501 |
| Affected transactions | 9 |
| Correct revenue | £9,350,831.84 |
| Revenue after incorrect mapping | £9,337,331.84 |
| Silent revenue discrepancy | £13,500.00 |

A separate diagnostic experiment reproduced the behaviour.

Glue represented the mixed numeric values as a DynamicFrame choice type containing integer and double branches. A double-only mapping converted the integer-valued prices into nulls.

The solution was to explicitly resolve the choice type before converting prices to a fixed-precision decimal representation.

```python
resolved = source.resolveChoice(
    specs=[("sale_price", "cast:double")]
)

df = resolved.toDF()

df = df.withColumn(
    "sale_price",
    col("sale_price").cast(DecimalType(12, 2))
)
```

The corrected transformation preserved all 501 transactions and reconciled the expected revenue.

### 3. Data quality must control publication

DataGuard evaluates nine explicit data quality rules before writing the curated dataset.

```text
Rules = [
    RowCount > 0,
    IsComplete "transaction_id",
    IsUnique "transaction_id",
    IsComplete "vehicle_id",
    IsComplete "sale_price",
    ColumnValues "sale_price" > 0,
    IsComplete "auction_timestamp",
    IsComplete "currency",
    ColumnValues "currency" = "GBP"
]
```

The failure scenario introduces six additional records containing:

- A duplicate transaction identifier.
- A missing vehicle identifier.
- A missing sale price.
- A negative sale price.
- An unexpected currency.
- A valid control record.

Five of the nine rules fail, preventing the defective dataset from reaching the curated write.

### 4. Columnar storage reduces analytical data scanned

An equivalent aggregation query was executed against the raw JSON and curated Parquet datasets during the console experiment.

| Storage format | Data scanned |
|---|---:|
| Raw JSON | 134.50 KB |
| Curated Parquet | 3.02 KB |
| Reduction | 97.75% |

Both queries returned equivalent business results.

This is a measured reduction in data scanned for a specific query and dataset, not a general performance guarantee or a measured billing reduction. Athena minimum billing thresholds also apply.

## Validation results

### Data quality and recovery

| Scenario | Raw records | Curated records | Quality score | Outcome |
|---|---:|---:|---:|---|
| Clean baseline | 501 | 501 | 100% | Published |
| Defective input | 507 | 501 | 44.44% | Rejected |
| Defective batch isolated | 501 | 501 | 100% | Recovered |
| Corrected batch replayed | 507 | 507 | 100% | Published |

The final recovered dataset contained 507 unique transactions, no tested defects and total revenue of £9,440,834.34.

The data quality score represents the proportion of rules passed, not the proportion of valid records.

### Implementation verification

| Validation | Console | CDK |
|---|---|---|
| Streaming ingestion | Passed | Passed |
| Schema discovery | Passed | Passed |
| Schema normalisation | Passed | Passed |
| Clean dataset publication | Passed | Passed |
| Defective dataset rejection | Passed | Passed |
| Curated dataset protection | Passed | Passed |
| Event-driven notification | Passed | Passed |
| Manual quarantine and recovery | Passed | Not repeated |
| Aggregate repeatability | Passed | Not repeated |
| Infrastructure cleanup | Passed | Passed |

The CDK implementation was deployed to AWS and validated through successful and deliberately failing end-to-end smoke tests.

Three local producer unit tests also passed, covering clean, defective and corrected datasets.

## Repository structure

```text
.
├── bin/
│   └── dataguard.ts
├── lib/
│   └── dataguard-stack.ts
├── glue/
│   └── auction_etl.py
├── scripts/
│   ├── produce.py
│   ├── test_produce.py
│   └── privacy_check.py
├── sql/
│   └── validation.sql
├── cdk.json
├── package.json
├── package-lock.json
├── requirements.txt
├── tsconfig.json
└── README.md
```

## Prerequisites

- Node.js 24 LTS.
- npm.
- Python 3.12 or later for local producer scripts.
- AWS CLI v2.
- An AWS sandbox account with appropriate deployment permissions.
- Locally configured AWS credentials or AWS IAM Identity Center access.

The AWS Glue ETL job uses the AWS-managed Python 3.11 runtime provided by Glue 5.0. This is independent of the local Python installation.

Fixed service names permit one DataGuard stack per account and region. The S3 bucket name and account-specific ARNs are generated dynamically.

The default deployment region is `eu-west-2` when no alternative region is configured.

## Local setup

Install the TypeScript dependencies:

```bash
npm ci
npm run build
```

Create an isolated Python environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

On Ubuntu, the appropriate Python `venv` package may need to be installed first.

Run the local validation checks:

```bash
python -m unittest discover -s scripts -p "test_*.py" -v
python scripts/privacy_check.py
npx tsc --noEmit
npx cdk synth
```

## Deployment

Configure the AWS region:

```bash
export AWS_REGION=eu-west-2
export AWS_DEFAULT_REGION="$AWS_REGION"
```

Verify your AWS identity locally:

```bash
aws sts get-caller-identity
```

Bootstrap the environment if it has not already been correctly bootstrapped:

```bash
npx cdk bootstrap
```

Review the proposed infrastructure and IAM changes:

```bash
npx cdk diff
```

Deploy without email notifications:

```bash
npx cdk deploy
```

Alternatively, deploy with an SNS email subscription:

```bash
npx cdk deploy --parameters AlertEmail=YOUR_EMAIL_ADDRESS
```

Replace the placeholder locally and confirm the subscription from your mailbox.

Never commit credentials or email addresses. The supplied email is visible to authorised AWS users through SNS and CloudFormation and may appear in local command history or process arguments.

## Demonstration runbook

### Step 1 — Ingest the clean dataset

```bash
python scripts/produce.py clean \
  --region eu-west-2 \
  --stream dataguard-auction-stream
```

The producer submits 501 synthetic transactions.

Wait for Firehose delivery and verify the raw objects in the deployed S3 bucket.

Firehose uses a 60-second buffering interval and a 1 MiB buffering size. Actual delivery timing may vary.

### Step 2 — Discover the raw schema

```bash
aws glue start-crawler \
  --name dataguard-raw-crawler \
  --region eu-west-2
```

Monitor the crawler:

```bash
aws glue get-crawler \
  --name dataguard-raw-crawler \
  --region eu-west-2 \
  --query 'Crawler.{State:State,LastRun:LastCrawl.Status}' \
  --output table
```

Wait until the crawler is `READY` and the last crawl has `SUCCEEDED`.

Verify the `dataguard_raw.raw` table and its discovered date partitions.

### Step 3 — Transform and validate

```bash
aws glue start-job-run \
  --job-name dataguard-auction-etl \
  --region eu-west-2
```

Wait for the job to succeed.

Using the `dataguard-workgroup` Athena workgroup, execute the queries in `sql/validation.sql`.

Expected baseline:

| Metric | Expected |
|---|---:|
| Total transactions | 501 |
| Unique transactions | 501 |
| Tested defects | 0 |
| Data quality score | 100% |
| Total revenue | £9,350,831.84 |

### Step 4 — Inject defective data

```bash
python scripts/produce.py invalid \
  --region eu-west-2 \
  --stream dataguard-auction-stream
```

Wait for delivery and verify the new raw object.

Rerun the crawler if the input introduces a new date partition.

Start the Glue ETL job again.

Expected behaviour:

- 507 raw records and 506 unique transaction identifiers.
- Four successful and five failed data quality rules.
- A data quality score of approximately 44.44%.
- Glue job failure caused by the data quality gate.
- EventBridge routing of the failed evaluation event.
- SNS notification if an email subscription is confirmed.
- The previous curated dataset remains unchanged.

Disable Athena query result reuse when validating the curated dataset after the failed run.

### Step 5 — Investigate and quarantine

Use Athena's `$path` metadata column to identify defective source objects.

Inspect the records before taking action.

Copy defective batch objects into the `quarantine/data-quality/` prefix, preserving unique object names. Verify the copies before deleting the corresponding raw objects.

Never delete valid baseline data. If delivery combines valid and defective records in the same object, isolate or reconstruct the records carefully.

Run the ETL job again after verifying the raw dataset has returned to its clean baseline.

### Step 6 — Replay corrected data

```bash
python scripts/produce.py corrected \
  --region eu-west-2 \
  --stream dataguard-auction-stream
```

Wait for delivery, discover any new partitions and rerun ETL.

Expected final results:

| Metric | Expected |
|---|---:|
| Total transactions | 507 |
| Unique transactions | 507 |
| Tested defects | 0 |
| Data quality score | 100% |
| Total revenue | £9,440,834.34 |

Corrected values and timestamps are synthetic demonstration choices. Real-world corrections require an authoritative data source and appropriate preservation of original event timestamps.

### Local dataset preview

The producer supports a dry-run mode:

```bash
python scripts/produce.py clean --dry-run
```

This emits newline-delimited JSON without contacting AWS.

The baseline seed and reference vehicle age year are fixed to reproduce the original experiment's mixed numeric values. Timestamps are generated at execution time.

Do not repeatedly submit the same dataset without resetting the environment. Kinesis and Firehose delivery do not provide exactly-once guarantees. Partial submissions require investigation rather than blind retries.

## Event-driven notifications

AWS Glue Data Quality publishes evaluation events to EventBridge.

The EventBridge rule matches failed data quality evaluations for the DataGuard ETL job and routes notifications to SNS.

The notification includes:

- Job name and execution identifier.
- Evaluation state and quality score.
- Passed, failed and skipped rule counts.
- Timestamp and AWS region.
- Data quality evaluation result identifier.
- Recommended investigation action.

The notification mechanism was successfully validated in AWS.

The current source uses a structured JSON notification format, which was introduced after the end-to-end smoke test to avoid escaped newline characters in email messages. This revision passed TypeScript compilation and CDK synthesis but has not been independently runtime-tested.

The rule monitors data quality failures, not every possible Glue infrastructure or execution failure.

## Design decisions

| Component | Sandbox configuration |
|---|---|
| Kinesis | One provisioned shard, 24-hour retention |
| Firehose | 1 MiB / 60-second buffering |
| Raw storage | JSON with UTC date-based prefixes |
| Curated storage | Snappy-compressed Parquet |
| S3 encryption | SSE-S3 |
| S3 public access | Blocked |
| Glue version | 5.0 |
| Glue workers | Two G.1X workers |
| Glue timeout | 10 minutes |
| Glue retries | Zero |
| Job bookmarks | Disabled |
| Publication strategy | Full refresh after quality validation |
| Dedicated log retention | Seven days |
| Quarantine | Manual |
| Deployment | AWS CDK with TypeScript |

The raw schema is discovered by a Glue crawler, while the curated schema is explicitly defined.

Spark history logs are directed to the application data lake. The Glue script itself is staged in the CDK bootstrap asset bucket.

## Limitations and production considerations

DataGuard is an educational sandbox, not a production-ready data platform.

Important limitations include:

- **Non-transactional publication:** the quality gate prevents rejected input from reaching the curated write, but an S3 overwrite is not atomic. A failure during publication can damage the previous snapshot.
- **Manual quarantine:** defective objects are identified and isolated by an operator. No automatic remediation is implemented.
- **Delivery semantics:** duplicate delivery and partial ingestion remain possible.
- **Limited alert coverage:** failures before data quality evaluation, including deserialisation errors, may not generate a DQ-specific notification.
- **No automatic orchestration:** crawler and ETL execution are manually initiated.
- **Aggregate repeatability:** repeated execution was validated using aggregate results, not complete row-level equivalence.
- **Anomaly detection:** statistical anomaly observations are distinct from explicit failed data quality rules.
- **IAM scope:** Glue uses an AWS-managed service role policy alongside scoped permissions. The policies have not undergone a formal least-privilege audit.
- **Logging:** dedicated logs have seven-day retention, but AWS services may create additional service-managed logs and metrics.

A production implementation could introduce transactional table formats, automated orchestration, broader failure monitoring, record-level quarantine, stronger schema contracts and more granular IAM controls.

These capabilities are intentionally outside the scope of this demonstration.

## Cleanup and costs

AWS resources deployed by this project may incur charges.

Provisioned Kinesis shards incur hourly charges while active. Firehose, Glue, Athena, S3, SNS and CloudWatch may also generate usage-based costs.

Save any required synthetic datasets and wait for active Glue jobs and crawlers to finish.

Destroy the application stack:

```bash
npx cdk destroy DataGuardStack
```

**Warning:** this permanently deletes the application S3 bucket and its contents.

The CDK-managed cleanup Lambda exists solely to support automatic S3 object deletion during stack destruction. It is not part of the data processing pipeline.

Verify that the stack, Kinesis stream, Firehose delivery stream and application bucket have been removed. Check for remaining service-managed logs and crawler-created catalog metadata.

The CDK bootstrap stack and its deployment assets are separate from the application and are not removed by this command.

Do not delete shared bootstrap infrastructure or deploy this destructive sandbox configuration over production data.

## Privacy

All auction transactions are synthetic.

This repository does not contain historical AWS account exports, operational logs, unredacted screenshots or original infrastructure inventories.

Before publishing changes, run:

```bash
python scripts/privacy_check.py
```

Review staged files and ensure credentials, account identifiers, email addresses, local configuration, generated CloudFormation templates and CDK output are excluded.

The privacy scanner is heuristic and does not replace a manual review.

## Project takeaway

Infrastructure health and data health are different concerns.

DataGuard demonstrates how successful ingestion and ETL can conceal incorrect business data, and how explicit data quality enforcement can prevent known defects from reaching downstream analytical consumers.

The objective is not simply to build a pipeline that runs successfully, but to build one whose outputs can be trusted against defined quality expectations.

## License

This project is licensed under the [MIT License](LICENSE).