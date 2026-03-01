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

# 1. READ Step Trainer data from the Trusted Zone
step_trainer_trusted = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="step_trainer_trusted"
)

# 2. READ Accelerometer data from the Trusted Zone
accelerometer_trusted = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="accelerometer_trusted"
)

# 3. Convert to Spark DataFrame to use SQL
step_trainer_trusted.toDF().createOrReplaceTempView("step_trainer_trusted")
accelerometer_trusted.toDF().createOrReplaceTempView("accelerometer_trusted")

# 4. JOIN both tables by matching timestamp
#    Each row will have Step Trainer + Accelerometer data at the same moment
machine_learning_curated_df = spark.sql("""
    SELECT 
        s.sensorReadingTime,
        s.serialNumber,
        s.distanceFromObject,
        a.user,
        a.x,
        a.y,
        a.z
    FROM step_trainer_trusted s
    INNER JOIN accelerometer_trusted a
    ON s.sensorReadingTime = a.timeStamp
""")

# 5. Convert back to DynamicFrame
machine_learning_curated = DynamicFrame.fromDF(
    machine_learning_curated_df,
    glueContext,
    "machine_learning_curated"
)

# 6. SAVE to the Curated Zone
glueContext.write_dynamic_frame.from_options(
    frame=machine_learning_curated,
    connection_type="s3",
    connection_options={
        "path": "s3://stedi-lakehouse-victor/machine_learning/curated/",
        "partitionKeys": []
    },
    format="json"
)

job.commit()
