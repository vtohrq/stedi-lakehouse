import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

# Initialize the Job
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# 1. READ raw data from the Landing Zone
customer_landing = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customer_landing"
)

# 2. Convert to Spark DataFrame to use SQL
customer_landing.toDF().createOrReplaceTempView("customer_landing")

# 3. FILTER only customers who agreed to share data for research
customer_trusted_df = spark.sql("""
    SELECT * FROM customer_landing
    WHERE shareWithResearchAsOfDate IS NOT NULL
    AND shareWithResearchAsOfDate != 0
""")

# 4. Convert back to DynamicFrame
customer_trusted = DynamicFrame.fromDF(customer_trusted_df, glueContext, "customer_trusted")

# 5. SAVE to the Trusted Zone
glueContext.write_dynamic_frame.from_options(
    frame=customer_trusted,
    connection_type="s3",
    connection_options={
        "path": "s3://stedi-lakehouse-victor/customer/trusted/",
        "partitionKeys": []
    },
    format="json"
)

job.commit()
