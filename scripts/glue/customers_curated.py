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

# 1. READ trusted customers (Trusted Zone)
customer_trusted = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customer_trusted"
)

# 2. READ trusted accelerometer data (Trusted Zone)
accelerometer_trusted = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="accelerometer_trusted"
)

# 3. Convert to Spark DataFrame to use SQL
customer_trusted.toDF().createOrReplaceTempView("customer_trusted")
accelerometer_trusted.toDF().createOrReplaceTempView("accelerometer_trusted")

# 4. JOIN both tables by email
#    Only keep customers who have accelerometer data
customers_curated_df = spark.sql("""
    SELECT DISTINCT c.*
    FROM customer_trusted c
    INNER JOIN accelerometer_trusted a
    ON c.email = a.user
""")

# 5. Convert back to DynamicFrame
customers_curated = DynamicFrame.fromDF(
    customers_curated_df,
    glueContext,
    "customers_curated"
)

# 6. SAVE to the Curated Zone
glueContext.write_dynamic_frame.from_options(
    frame=customers_curated,
    connection_type="s3",
    connection_options={
        "path": "s3://stedi-lakehouse-victor/customer/curated/",
        "partitionKeys": []
    },
    format="json"
)

job.commit()
