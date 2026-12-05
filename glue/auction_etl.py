import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrameCollection
from awsgluedq.transforms import EvaluateDataQuality
from awsglue.dynamicframe import DynamicFrame

# Script generated for node Convert Auction Data Types
def MyTransform(glueContext, dfc) -> DynamicFrameCollection:
    from awsglue.dynamicframe import DynamicFrame, DynamicFrameCollection
    from pyspark.sql.functions import col, to_timestamp
    from pyspark.sql.types import DecimalType

    logger = glueContext.get_logger()

    # Retrieve the original DynamicFrame
    source = dfc.select(list(dfc.keys())[0])

    # Resolve mixed numeric types
    resolved = source.resolveChoice(
        specs=[("sale_price", "cast:double")]
    )

    # Convert to Spark DataFrame
    df = resolved.toDF()

    # Convert financial data to fixed precision
    df = df.withColumn(
        "sale_price",
        col("sale_price").cast(DecimalType(12, 2))
    )

    # Convert timestamp strings
    df = df.withColumn(
        "auction_timestamp",
        to_timestamp(col("auction_timestamp"))
    )

    # Runtime diagnostics
    record_count = df.count()
    null_prices = df.filter(col("sale_price").isNull()).count()
    null_timestamps = df.filter(col("auction_timestamp").isNull()).count()

    logger.info(f"DATAGUARD | Output records: {record_count}")
    logger.info(f"DATAGUARD | Null sale prices: {null_prices}")
    logger.info(f"DATAGUARD | Null timestamps: {null_timestamps}")

    df.printSchema()

    if record_count == 0:
        raise RuntimeError("DATAGUARD | Empty dataset")

    # Return the transformed dataset
    result = DynamicFrame.fromDF(
        df,
        glueContext,
        "converted_auction_data"
    )

    return DynamicFrameCollection(
        {"converted_auction_data": result},
        glueContext
    )
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'RAW_DATABASE', 'TARGET_PATH'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Script generated for node Raw Auction Transactions
RawAuctionTransactions_ = glueContext.create_dynamic_frame.from_catalog(database=args["RAW_DATABASE"], table_name="raw", transformation_ctx="RawAuctionTransactions_")

# Script generated for node Convert Auction Data Types
ConvertAuctionDataTypes_ = MyTransform(glueContext, DynamicFrameCollection({"RawAuctionTransactions_": RawAuctionTransactions_}, glueContext))

# Script generated for node Select Converted Auction Data
SelectConvertedAuctionData_ = SelectFromCollection.apply(dfc=ConvertAuctionDataTypes_, key=list(ConvertAuctionDataTypes_.keys())[0], transformation_ctx="SelectConvertedAuctionData_")

# Script generated for node Evaluate Auction Data Quality
EvaluateAuctionDataQuality__ruleset = """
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

"""

EvaluateAuctionDataQuality_ = EvaluateDataQuality().process_rows(frame=SelectConvertedAuctionData_, ruleset=EvaluateAuctionDataQuality__ruleset, publishing_options={"dataQualityEvaluationContext": "EvaluateAuctionDataQuality_", "enableDataQualityCloudWatchMetrics": True, "enableDataQualityResultsPublishing": True}, additional_options={"observations.scope":"ALL","performanceTuning.caching":"CACHE_NOTHING"})

assert EvaluateAuctionDataQuality_[EvaluateDataQuality.DATA_QUALITY_RULE_OUTCOMES_KEY].filter(lambda x: x["Outcome"] != "Passed").count() == 0, "The job failed due to failing DQ rules for node: SelectConvertedAuctionData_"

# Script generated for node originalData
originalData_ = SelectFromCollection.apply(dfc=EvaluateAuctionDataQuality_, key="originalData", transformation_ctx="originalData_")

# Script generated for node Write Auction Parquet

# DATAGUARD - Curated dataset full refresh

target_path = args["TARGET_PATH"]

logger = glueContext.get_logger()

curated_df = originalData_.toDF()

logger.info("DATAGUARD | Data quality gate passed")
logger.info("DATAGUARD | Starting curated dataset overwrite")

curated_df.write \
    .mode("overwrite") \
    .option("compression", "snappy") \
    .parquet(target_path)

logger.info("DATAGUARD | Curated dataset successfully refreshed")

job.commit()
