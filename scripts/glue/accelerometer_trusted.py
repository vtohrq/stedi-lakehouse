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

# 1. READ accelerometer data from the Landing Zone
accelerometer_landing = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="accelerometer_landing"
)

# 2. READ customers who agreed to share data for research (Trusted Zone)
customer_trusted = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customer_trusted"
)

# 3. Convert to Spark DataFrame to use SQL
accelerometer_landing.toDF().createOrReplaceTempView("accelerometer_landing")
customer_trusted.toDF().createOrReplaceTempView("customer_trusted")

# 4. JOIN both tables by email
#    Only keep accelerometer readings from customers who agreed to research
accelerometer_trusted_df = spark.sql("""
    SELECT a.*
    FROM accelerometer_landing a
    INNER JOIN customer_trusted c
    ON a.user = c.email
""")

# 5. Convert back to DynamicFrame
accelerometer_trusted = DynamicFrame.fromDF(
    accelerometer_trusted_df,
    glueContext,
    "accelerometer_trusted"
)

# 6. SAVE to the Trusted Zone
glueContext.write_dynamic_frame.from_options(
    frame=accelerometer_trusted,
    connection_type="s3",
    connection_options={
        "path": "s3://stedi-lakehouse-victor/accelerometer/trusted/",
        "partitionKeys": []
    },
    format="json"
)

job.commit()
