import * as cdk from "aws-cdk-lib";
import { Construct } from "constructs";
import * as s3 from "aws-cdk-lib/aws-s3";
import * as assets from "aws-cdk-lib/aws-s3-assets";
import * as iam from "aws-cdk-lib/aws-iam";
import * as kinesis from "aws-cdk-lib/aws-kinesis";
import * as firehose from "aws-cdk-lib/aws-kinesisfirehose";
import * as glue from "aws-cdk-lib/aws-glue";
import * as logs from "aws-cdk-lib/aws-logs";
import * as athena from "aws-cdk-lib/aws-athena";
import * as sns from "aws-cdk-lib/aws-sns";
import * as events from "aws-cdk-lib/aws-events";
import * as targets from "aws-cdk-lib/aws-events-targets";
import * as path from "path";

export class DataGuardStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);
    cdk.Tags.of(this).add("Project", "DataGuard");
    cdk.Tags.of(this).add("Environment", "Sandbox");
    const email = new cdk.CfnParameter(this, "AlertEmail", {
      type: "String",
      default: "",
      description:
        "Optional SNS email; supply at deploy time, never commit it.",
    });
    const hasEmail = new cdk.CfnCondition(this, "HasEmail", {
      expression: cdk.Fn.conditionNot(
        cdk.Fn.conditionEquals(email.valueAsString, ""),
      ),
    });
    const bucket = new s3.Bucket(this, "Lake", {
      encryption: s3.BucketEncryption.S3_MANAGED,
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      objectOwnership: s3.ObjectOwnership.BUCKET_OWNER_ENFORCED,
      enforceSSL: true,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      autoDeleteObjects: true,
    });
    const uri = (prefix: string) => `s3://${bucket.bucketName}/${prefix}`;
    const stream = new kinesis.Stream(this, "Stream", {
      streamName: "dataguard-auction-stream",
      shardCount: 1,
      retentionPeriod: cdk.Duration.hours(24),
      encryption: kinesis.StreamEncryption.MANAGED,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });
    const logGroup = (id: string, name: string) =>
      new logs.LogGroup(this, id, {
        logGroupName: name,
        retention: logs.RetentionDays.ONE_WEEK,
        removalPolicy: cdk.RemovalPolicy.DESTROY,
      });
    const fireLogs = logGroup(
      "FirehoseLogs",
      "/aws/kinesisfirehose/dataguard-auction-delivery",
    );
    const fireLogStream = new logs.LogStream(this, "DeliveryLogs", {
      logGroup: fireLogs,
      logStreamName: "DestinationDelivery",
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });
    const fireRole = new iam.Role(this, "FirehoseRole", {
      assumedBy: new iam.ServicePrincipal("firehose.amazonaws.com"),
    });
    stream.grantRead(fireRole);
    fireRole.addToPolicy(
      new iam.PolicyStatement({
        actions: [
          "kinesis:DescribeStream",
          "kinesis:DescribeStreamSummary",
          "kinesis:ListShards",
        ],
        resources: [stream.streamArn],
      }),
    );
    fireRole.addToPolicy(
      new iam.PolicyStatement({
        actions: [
          "s3:GetBucketLocation",
          "s3:ListBucket",
          "s3:ListBucketMultipartUploads",
        ],
        resources: [bucket.bucketArn],
      }),
    );
    fireRole.addToPolicy(
      new iam.PolicyStatement({
        actions: ["s3:AbortMultipartUpload", "s3:GetObject", "s3:PutObject"],
        resources: [
          bucket.arnForObjects("raw/*"),
          bucket.arnForObjects("errors/*"),
        ],
      }),
    );
    fireLogs.grantWrite(fireRole);
    const delivery = new firehose.CfnDeliveryStream(this, "Delivery", {
      deliveryStreamName: "dataguard-auction-delivery",
      deliveryStreamType: "KinesisStreamAsSource",
      kinesisStreamSourceConfiguration: {
        kinesisStreamArn: stream.streamArn,
        roleArn: fireRole.roleArn,
      },
      extendedS3DestinationConfiguration: {
        bucketArn: bucket.bucketArn,
        roleArn: fireRole.roleArn,
        prefix:
          "raw/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/",
        errorOutputPrefix:
          "errors/!{firehose:error-output-type}/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/",
        bufferingHints: { sizeInMBs: 1, intervalInSeconds: 60 },
        compressionFormat: "UNCOMPRESSED",
        processingConfiguration: {
          enabled: true,
          processors: [{ type: "AppendDelimiterToRecord" }],
        },
        cloudWatchLoggingOptions: {
          enabled: true,
          logGroupName: fireLogs.logGroupName,
          logStreamName: fireLogStream.logStreamName,
        },
      },
    });
    delivery.node.addDependency(fireRole, fireLogStream);
    delivery.node.addDependency(fireRole.node.findChild("DefaultPolicy"));
    const rawDb = new glue.CfnDatabase(this, "RawDatabase", {
      catalogId: this.account,
      databaseInput: { name: "dataguard_raw" },
    });
    const curatedDb = new glue.CfnDatabase(this, "CuratedDatabase", {
      catalogId: this.account,
      databaseInput: { name: "dataguard_curated" },
    });
    const glueRole = (id: string) =>
      new iam.Role(this, id, {
        assumedBy: new iam.ServicePrincipal("glue.amazonaws.com"),
        managedPolicies: [
          iam.ManagedPolicy.fromAwsManagedPolicyName(
            "service-role/AWSGlueServiceRole",
          ),
        ],
      });
    const crawlerRole = glueRole("CrawlerRole");
    bucket.grantRead(crawlerRole, "raw/*");
    const crawler = new glue.CfnCrawler(this, "Crawler", {
      name: "dataguard-raw-crawler",
      role: crawlerRole.roleArn,
      databaseName: rawDb.ref,
      targets: { s3Targets: [{ path: uri("raw/") }] },
      recrawlPolicy: { recrawlBehavior: "CRAWL_EVERYTHING" },
      schemaChangePolicy: {
        updateBehavior: "UPDATE_IN_DATABASE",
        deleteBehavior: "DEPRECATE_IN_DATABASE",
      },
    });
    crawler.node.addDependency(
      crawlerRole,
      rawDb,
      crawlerRole.node.findChild("DefaultPolicy"),
    );
    const columns = Object.entries({
      transaction_id: "string",
      vehicle_id: "string",
      make: "string",
      model: "string",
      vehicle_year: "int",
      mileage: "int",
      fuel_type: "string",
      sale_price: "decimal(12,2)",
      currency: "string",
      auction_location: "string",
      auction_timestamp: "timestamp",
      year: "string",
      month: "string",
      day: "string",
    }).map(([name, type]) => ({ name, type }));
    const table = new glue.CfnTable(this, "CuratedTable", {
      catalogId: this.account,
      databaseName: curatedDb.ref,
      tableInput: {
        name: "auction_transactions",
        tableType: "EXTERNAL_TABLE",
        parameters: { classification: "parquet" },
        partitionKeys: [],
        storageDescriptor: {
          columns,
          location: uri("curated/auction_transactions/"),
          inputFormat:
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
          outputFormat:
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
          serdeInfo: {
            serializationLibrary:
              "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
          },
        },
      },
    });
    const etlRole = glueRole("EtlRole");
    bucket.grantRead(etlRole, "raw/*");
    for (const prefix of ["curated/*", "glue-assets/*"])
      bucket.grantReadWrite(etlRole, prefix);
    etlRole.addToPolicy(
      new iam.PolicyStatement({
        actions: ["s3:PutObject"],
        resources: [
          bucket.arnForObjects("curated_$folder$"),
          bucket.arnForObjects("glue-assets_$folder$"),
        ],
      }),
    );
    etlRole.addToPolicy(
      new iam.PolicyStatement({
        actions: ["glue:PublishDataQuality", "cloudwatch:PutMetricData"],
        resources: ["*"],
      }),
    );
    const script = new assets.Asset(this, "EtlScript", {
      path: path.join(__dirname, "../glue/auction_etl.py"),
    });
    script.grantRead(etlRole);
    const errorLogs = logGroup("GlueErrorLogs", "/dataguard/glue/error");
    const outputLogs = logGroup("GlueOutputLogs", "/dataguard/glue/output");
    errorLogs.grantWrite(etlRole);
    outputLogs.grantWrite(etlRole);
    const job = new glue.CfnJob(this, "Job", {
      name: "dataguard-auction-etl",
      role: etlRole.roleArn,
      command: {
        name: "glueetl",
        pythonVersion: "3",
        scriptLocation: script.s3ObjectUrl,
      },
      glueVersion: "5.0",
      workerType: "G.1X",
      numberOfWorkers: 2,
      timeout: 10,
      maxRetries: 0,
      executionProperty: { maxConcurrentRuns: 1 },
      executionClass: "STANDARD",
      defaultArguments: {
        "--RAW_DATABASE": "dataguard_raw",
        "--TARGET_PATH": uri("curated/auction_transactions/"),
        "--TempDir": uri("glue-assets/temp/"),
        "--spark-event-logs-path": uri("glue-assets/spark-logs/"),
        "--enable-spark-ui": "true",
        "--enable-metrics": "",
        "--enable-job-insights": "true",
        "--enable-observability-metrics": "true",
        "--enable-glue-datacatalog": "",
        "--job-bookmark-option": "job-bookmark-disable",
        "--job-language": "python",
        "--custom-logGroup-prefix": "/dataguard/glue",
      },
    });
    job.node.addDependency(
      etlRole,
      table,
      errorLogs,
      outputLogs,
      etlRole.node.findChild("DefaultPolicy"),
    );
    const workgroup = new athena.CfnWorkGroup(this, "Workgroup", {
      name: "dataguard-workgroup",
      recursiveDeleteOption: true,
      workGroupConfiguration: {
        enforceWorkGroupConfiguration: true,
        publishCloudWatchMetricsEnabled: true,
        bytesScannedCutoffPerQuery: 104857600,
        resultConfiguration: {
          outputLocation: uri("athena-results/"),
          encryptionConfiguration: { encryptionOption: "SSE_S3" },
        },
      },
    });
    const topic = new sns.Topic(this, "Alerts", {
      topicName: "dataguard-quality-alerts",
    });
    const subscription = new sns.CfnSubscription(this, "EmailSubscription", {
      protocol: "email",
      endpoint: email.valueAsString,
      topicArn: topic.topicArn,
    });
    subscription.cfnOptions.condition = hasEmail;
    const rule = new events.Rule(this, "QualityFailure", {
      ruleName: "dataguard-quality-failure-rule",
      eventPattern: {
        source: ["aws.glue-dataquality"],
        detailType: ["Data Quality Evaluation Results Available"],
        detail: {
          context: {
            contextType: ["GLUE_JOB"],
            jobName: ["dataguard-auction-etl"],
          },
          state: ["FAILED"],
        },
      },
    });
    rule.addTarget(
      new targets.SnsTopic(topic, {
        message: events.RuleTargetInput.fromObject({
          alert: "DATAGUARD - DATA QUALITY ALERT",
          job: events.EventField.fromPath("$.detail.context.jobName"),
          runId: events.EventField.fromPath("$.detail.context.jobId"),
          state: events.EventField.fromPath("$.detail.state"),
          qualityScore: events.EventField.fromPath("$.detail.score"),
          rulesPassed: events.EventField.fromPath("$.detail.numRulesSucceeded"),
          rulesFailed: events.EventField.fromPath("$.detail.numRulesFailed"),
          rulesSkipped: events.EventField.fromPath("$.detail.numRulesSkipped"),
          timestamp: events.EventField.fromPath("$.time"),
          region: events.EventField.fromPath("$.region"),
          resultId: events.EventField.fromPath("$.detail.resultId"),
          action:
            "Investigate and quarantine defective input before reprocessing.",
        }),
      }),
    );
    for (const [key, value] of Object.entries({
      BucketName: bucket.bucketName,
      StreamName: stream.streamName,
      CrawlerName: "dataguard-raw-crawler",
      JobName: "dataguard-auction-etl",
      WorkgroupName: "dataguard-workgroup",
      TopicArn: topic.topicArn,
    }))
      new cdk.CfnOutput(this, key, { value });
  }
}
