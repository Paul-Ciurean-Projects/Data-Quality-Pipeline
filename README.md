# AWS DataGuard

**A data quality pipeline on AWS with event-driven ingestion and failure notifications, built with AWS CDK and TypeScript.**

**Medium article:** [Your Data Pipeline Succeeded. But Can You Trust Your Data?](https://medium.com/@paul_0307/your-data-pipeline-succeeded-but-can-you-trust-your-data-0ea1149332ed).

A successful data pipeline does not necessarily produce trustworthy data. Infrastructure can remain healthy, ingestion can succeed, and ETL jobs can complete while incorrect data silently reaches downstream consumers.

DataGuard demonstrates how schema normalisation, data quality enforcement and event-driven notifications can help prevent defective data from reaching an analytical dataset.

The project uses a fully synthetic vehicle-auction dataset and was implemented, investigated and validated through both the AWS Management Console and AWS CDK.

## Contents

[Architecture](#architecture) · [Engineering findings](#key-engineering-findings) · [Validation results](#validation-results) · [Repository structure](#repository-structure) · [Setup](#local-setup) · [Deployment](#deployment) · [Demonstration runbook](#demonstration-runbook) · [Article testing companion](#article-testing-companion) · [Limitations](#limitations-and-production-considerations) · [Cleanup](#cleanup-and-costs)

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

The pipeline separates ingestion, transformation, validation, publication and operational notification. Ingestion and data quality failure notifications are event-driven; crawler execution, ETL execution and quarantine are manually initiated.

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

A separate diagnostic experiment reproduced the behaviour of the mixed numeric branches. The exact original visual ETL configuration could not be reconstructed, and the standalone diagnostic script is not included in this repository.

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

The corrected transformation preserved all 501 transactions and reconciled the expected revenue. The intermediate double conversion is sufficient for this synthetic experiment but does not guarantee exact decimal precision for arbitrary financial inputs. Production financial data requires an explicit precision and rounding policy.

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
├── testing/
│   ├── scripts/
│   ├── sql/
│   └── README.md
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

Run the following commands from the repository root, with the virtual environment active and the same AWS profile and region used for deployment. The examples use a Bash shell.

```bash
export AWS_REGION=eu-west-2
export AWS_DEFAULT_REGION="$AWS_REGION"
export AWS_PAGER=""
BUCKET=$(aws cloudformation describe-stacks --stack-name DataGuardStack \
  --query "Stacks[0].Outputs[?OutputKey=='BucketName'].OutputValue | [0]" --output text)
printf '%s\n' "$BUCKET"
```

Confirm that `BUCKET` is the application bucket before continuing. Use a fresh stack for each test sequence.

```bash
raw_objects() {
  aws s3 ls "s3://$BUCKET/raw/" --recursive
}

crawl() {
  aws glue start-crawler --name dataguard-raw-crawler || return
  until [ "$(aws glue get-crawler --name dataguard-raw-crawler \
    --query 'Crawler.State' --output text)" = READY ]; do sleep 10; done
  aws glue get-crawler --name dataguard-raw-crawler \
    --query 'Crawler.LastCrawl.{Status:Status,Error:ErrorMessage}' --output table
  [ "$(aws glue get-crawler --name dataguard-raw-crawler \
    --query 'Crawler.LastCrawl.Status' --output text)" = SUCCEEDED ]
}

etl() {
  local run state
  run=$(aws glue start-job-run --job-name dataguard-auction-etl \
    --query JobRunId --output text) || return
  while true; do
    state=$(aws glue get-job-run --job-name dataguard-auction-etl \
      --run-id "$run" --query 'JobRun.JobRunState' --output text) || return
    case "$state" in
      STARTING|RUNNING|STOPPING|WAITING) sleep 10 ;;
      *) break ;;
    esac
  done
  aws glue get-job-run --job-name dataguard-auction-etl --run-id "$run" \
    --query 'JobRun.{Id:Id,State:JobRunState,Error:ErrorMessage}' --output table || return
  [ "$state" = "${1:-SUCCEEDED}" ]
}

athena() {
  local query_id state
  query_id=$(aws athena start-query-execution --work-group dataguard-workgroup \
    --query-string "$1" --result-reuse-configuration '{"ResultReuseByAgeConfiguration":{"Enabled":false}}' \
    --query QueryExecutionId --output text) || return
  while true; do
    state=$(aws athena get-query-execution --query-execution-id "$query_id" \
      --query 'QueryExecution.Status.State' --output text) || return
    case "$state" in
      QUEUED|RUNNING) sleep 3 ;;
      SUCCEEDED) break ;;
      *) aws athena get-query-execution --query-execution-id "$query_id" \
           --query 'QueryExecution.Status' --output table
         return 1 ;;
    esac
  done
  aws athena get-query-results --query-execution-id "$query_id" \
    --query 'ResultSet.Rows[*].Data[*].VarCharValue' --output json
}

raw_counts() {
  athena 'SELECT count(*) AS raw_rows, count(DISTINCT transaction_id) AS unique_ids FROM dataguard_raw.raw'
}

curated_counts() {
  athena "$(sed -n '2,10p' sql/validation.sql)"
}
```

### Step 1 — Publish the clean dataset

```bash
python scripts/produce.py clean --region "$AWS_REGION"
raw_objects
```

Repeat `raw_objects` until the batch is delivered. Firehose buffers records for about 60 seconds and delivery can take longer. Then run:

```bash
crawl
raw_counts
etl
curated_counts
```

Expect 501 raw and curated rows, 501 unique IDs, zero tested defects, a 100% quality score in the Glue job's Data Quality results, and £9,350,831.84 in curated revenue. Record the curated result for comparison.

### Step 2 — Reject defective data

```bash
python scripts/produce.py invalid --region "$AWS_REGION"
raw_objects
```

Repeat `raw_objects` until the new object or objects appear. Then run:

```bash
crawl
raw_counts
etl FAILED
curated_counts
athena "$(sed -n '12,14p' sql/validation.sql)"
```

Expect 507 raw rows and 506 unique IDs. Check that the Glue run failed at the quality gate, with four passed rules and five failed rules. Compare the curated result against the clean baseline. If you deployed with an email address and confirmed the subscription, check your inbox for the failed evaluation notification.

### Step 3 — Quarantine and recover

Take each suspect key from the previous query's `$path` result. Inspect the whole object before moving it. The clean batch also contains `TXN-0001`.

```bash
RAW_KEY='raw/year=YYYY/month=MM/day=DD/REPLACE_WITH_EXACT_OBJECT_NAME'
aws s3 cp "s3://$BUCKET/$RAW_KEY" -
```

For each object containing only the defective batch, copy it, check the copied contents byte for byte, and remove the original only if the checks succeed. If an object mixes clean and defective records, isolate them before proceeding.

```bash
QUARANTINE_KEY="quarantine/data-quality/$RAW_KEY"
work_dir=$(mktemp -d)
aws s3 cp "s3://$BUCKET/$RAW_KEY" "$work_dir/raw" &&
  aws s3 cp "s3://$BUCKET/$RAW_KEY" "s3://$BUCKET/$QUARANTINE_KEY" &&
  aws s3 cp "s3://$BUCKET/$QUARANTINE_KEY" "$work_dir/quarantined" &&
  cmp "$work_dir/raw" "$work_dir/quarantined" &&
  aws s3 rm "s3://$BUCKET/$RAW_KEY"
rm -f "$work_dir/raw" "$work_dir/quarantined"
rmdir "$work_dir"
```

```bash
raw_counts
etl
curated_counts
etl
curated_counts
```

Expect 501 raw rows before restarting ETL. Compare both curated results against the original baseline.

### Step 4 — Replay corrected data

```bash
python scripts/produce.py corrected --region "$AWS_REGION"
raw_objects
```

Repeat `raw_objects` until the corrected batch is delivered. Then run:

```bash
crawl
raw_counts
etl
curated_counts
```

Expect 507 raw and curated rows, 507 unique IDs, zero tested defects, a 100% quality score, and £9,440,834.34 in curated revenue.

### Local dataset preview

The producer supports a dry-run mode:

```bash
python scripts/produce.py clean --dry-run
```

This emits newline-delimited JSON without contacting AWS.

The baseline seed and reference vehicle age year are fixed to reproduce the original experiment's mixed numeric values. Timestamps are generated at execution time.

Do not repeatedly submit the same dataset without resetting the environment. Kinesis and Firehose delivery do not provide exactly-once guarantees. Partial submissions require investigation rather than blind retries.

## Article testing companion

To reproduce the project from a fresh AWS sandbox, follow [Deployment](#deployment), the [Demonstration runbook](#demonstration-runbook), and [Cleanup and costs](#cleanup-and-costs). This sequence covers the full pipeline from ingestion through quality checks, quarantine, and corrected replay.

To reproduce the article's experiments, follow the [testing guide](testing/README.md) after deployment. It contains the original synthetic batch producers, a reconstructed first-record sender, and Athena queries for malformed JSON ingestion, raw-to-curated reconciliation, defect injection, object-level quarantine, aggregate repeatability, and corrected replay.

Use either the consolidated `scripts/produce.py` runbook above or the historical producers in `testing/scripts/`, not both against the same dataset. Start with an empty sandbox. The final ETL implementation already resolves mixed numeric types, so the historical silent price loss is not expected when running the fixed job.

The historical clean producer uses the current year, whereas the consolidated producer fixes the reference year. Historical revenue figures and the number of integer-valued prices may therefore differ when using the historical producer in later years. The companion package has not been independently executed end to end in AWS.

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

The rule monitors data quality failures, not every possible Glue infrastructure or execution failure. Event delivery is best effort; production monitoring should also cover job failures and dataset freshness.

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

Verify deletion using the same profile and region. The stack, stream and delivery-stream lookups should report that each resource is missing. The bucket check should return HTTP 404 with an account identity that has permission to check that bucket. An access-denied response does not establish deletion.

```bash
aws cloudformation describe-stacks --stack-name DataGuardStack
aws kinesis describe-stream-summary --stream-name dataguard-auction-stream
aws firehose describe-delivery-stream --delivery-stream-name dataguard-auction-delivery
aws s3api head-bucket --bucket "$BUCKET"
aws logs describe-log-groups --log-group-name-prefix /dataguard/ --query 'logGroups[].logGroupName'
aws logs describe-log-groups --log-group-name-prefix /aws-glue/jobs/ --query 'logGroups[].logGroupName'
```

The application stack owns the Glue databases, job and crawler, Athena workgroup, EventBridge rule, and SNS topic. The log queries help identify any service-created log groups after stack deletion. In a shared account, check ownership before removing a log group. For a confirmed leftover owned by this run, use `aws logs delete-log-group --log-group-name EXACT_LOG_GROUP_NAME`.

CDK bootstrap infrastructure and its cached deployment assets have a separate lifecycle. Keep them in a shared account. If you created a dedicated, disposable bootstrap stack solely for this run, delete it separately after the application stack. Any bootstrap resources retained by CloudFormation must be reviewed separately before removal.

```bash
aws cloudformation delete-stack --stack-name CDKToolkit
aws cloudformation wait stack-delete-complete --stack-name CDKToolkit
```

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
