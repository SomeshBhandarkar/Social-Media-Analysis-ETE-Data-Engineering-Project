import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node AWS Glue Data Catalog
AWSGlueDataCatalog_node1756605043383 = glueContext.create_dynamic_frame.from_catalog(database="social-media-cleansed-json-db", table_name="raw_csv_stats", transformation_ctx="AWSGlueDataCatalog_node1756605043383")

# Script generated for node AWS Glue Data Catalog
AWSGlueDataCatalog_node1756604952248 = glueContext.create_dynamic_frame.from_catalog(database="social-media-cleansed-json-db", table_name="social_media_cleansed", transformation_ctx="AWSGlueDataCatalog_node1756604952248")

# Script generated for node Join
Join_node1756605122066 = Join.apply(frame1=AWSGlueDataCatalog_node1756605043383, frame2=AWSGlueDataCatalog_node1756604952248, keys1=["category_id"], keys2=["id"], transformation_ctx="Join_node1756605122066")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=Join_node1756605122066, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1756604759893", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1756605373572 = glueContext.getSink(path="s3://social-media-analysis-analytics-data-useast1", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=["region", "category_id"], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1756605373572")
AmazonS3_node1756605373572.setCatalogInfo(catalogDatabase="db_social_media_analytics",catalogTableName="social_media-final_data")
AmazonS3_node1756605373572.setFormat("glueparquet", compression="snappy")
AmazonS3_node1756605373572.writeFrame(Join_node1756605122066)
job.commit()