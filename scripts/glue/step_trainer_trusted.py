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

# 1. READ raw Step Trainer data from the Landing Zone
step_trainer_landing = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="step_trainer_landing"
)

# 2. READ curated customers (Curated Zone)
customers_curated = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customers_curated"
)

# 3. Convert to Spark DataFrame to use SQL
step_trainer_landing.toDF().createOrReplaceTempView("step_trainer_landing")
customers_curated.toDF().createOrReplaceTempView("customers_curated")

# 4. JOIN by serial number
#    Only keep Step Trainer records from curated customers
step_trainer_trusted_df = spark.sql("""
    SELECT DISTINCT s.*
    FROM step_trainer_landing s
    INNER JOIN customers_curated c
    ON s.serialNumber = c.serialNumber
""")

# 5. Convert back to DynamicFrame
step_trainer_trusted = DynamicFrame.fromDF(
    step_trainer_trusted_df,
    glueContext,
    "step_trainer_trusted"
)

# 6. SAVE to the Trusted Zone
glueContext.write_dynamic_frame.from_options(
    frame=step_trainer_trusted,
    connection_type="s3",
    connection_options={
        "path": "s3://stedi-lakehouse-victor/step_trainer/trusted/",
        "partitionKeys": []
    },
    format="json"
)

job.commit()
