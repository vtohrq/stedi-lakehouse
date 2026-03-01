CREATE EXTERNAL TABLE IF NOT EXISTS accelerometer_landing (
    timeStamp   BIGINT,
    user        STRING,
    x           DOUBLE,
    y           DOUBLE,
    z           DOUBLE
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION 's3://stedi-lakehouse-victor/accelerometer/landing/'
TBLPROPERTIES ('classification'='json');
