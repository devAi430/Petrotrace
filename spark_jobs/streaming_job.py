"""
Enhanced Spark streaming job with improved error handling, monitoring, and Azure integration.
"""
import argparse
import logging
import os
from datetime import datetime, timezone
from typing import Dict, Any, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.streaming import StreamingQuery

from spark_jobs.schemas import get_telemetry_schema
from spark_jobs.utils import S3PathManager, SnowflakeConnector, AzureConnector
from observability import datadog_metrics as dd

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class SparkJobConfig:
    """Configuration management for Spark job."""
    
    def __init__(self):
        self.kafka_broker = os.getenv("KAFKA_BROKER", "localhost:9092")
        self.kafka_topic = os.getenv("KAFKA_TOPIC", "telemetry.raw")
        self.s3_prefix = os.getenv("S3_PREFIX", "s3a://")
        self.azure_storage_account = os.getenv("AZURE_STORAGE_ACCOUNT")
        self.azure_container = os.getenv("AZURE_CONTAINER", "telemetry")
        self.checkpoint_location = os.getenv("CHECKPOINT_LOCATION", "/tmp/checkpoints")
        self.batch_interval = os.getenv("BATCH_INTERVAL", "30 seconds")
        self.watermark_delay = os.getenv("WATERMARK_DELAY", "2 minutes")
        self.anomaly_threshold = float(os.getenv("ANOMALY_THRESHOLD", "3.0"))
        self.enable_snowflake = os.getenv("ENABLE_SNOWFLAKE", "false").lower() == "true"
        self.enable_azure = os.getenv("ENABLE_AZURE", "false").lower() == "true"

class EnhancedSparkSession:
    """Enhanced Spark session with optimized configurations."""
    
    @staticmethod
    def create(app_name: str = "petrotrace-streaming") -> SparkSession:
        """Create optimized Spark session."""
        builder = (SparkSession.builder
                  .appName(app_name)
                  .config("spark.sql.adaptive.enabled", "true")
                  .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
                  .config("spark.sql.adaptive.skewJoin.enabled", "true")
                  .config("spark.sql.streaming.metricsEnabled", "true")
                  .config("spark.sql.streaming.ui.enabled", "true")
                  .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                  .config("spark.sql.shuffle.partitions", "200")
                  .config("spark.sql.streaming.checkpointLocation.deleteTmpCheckpointDir", "true"))
        
        if os.getenv("AZURE_STORAGE_ACCOUNT"):
            builder = (builder
                      .config("spark.hadoop.fs.azure.account.auth.type", "OAuth")
                      .config("spark.hadoop.fs.azure.account.oauth.provider.type", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
                      .config("spark.hadoop.fs.azure.account.oauth2.client.id", os.getenv("AZURE_CLIENT_ID"))
                      .config("spark.hadoop.fs.azure.account.oauth2.client.secret", os.getenv("AZURE_CLIENT_SECRET"))
                      .config("spark.hadoop.fs.azure.account.oauth2.client.endpoint", f"https://login.microsoftonline.com/{os.getenv('AZURE_TENANT_ID')}/oauth2/token"))
        
        return builder.getOrCreate()

class DataQualityProcessor:
    """Enhanced data quality processing with comprehensive validation."""
    
    METRIC_WHITELIST = ["pressure", "temperature", "flow", "vibration", "power", "efficiency"]
    
    METRIC_RANGES = {
        "pressure": (0, 2000),
        "temperature": (-50, 200),
        "flow": (0, 5000),
        "vibration": (0, 50),
        "power": (0, 2000),
        "efficiency": (0, 100)
    }
    
    @classmethod
    def apply_quality_checks(cls, df: DataFrame) -> DataFrame:
        """Apply comprehensive data quality checks."""
        # Basic null checks
        df_clean = df.dropna(subset=["ts", "site_id", "asset_id", "metric", "value"])
        
        # Metric whitelist
        df_clean = df_clean.filter(F.col("metric").isin(cls.METRIC_WHITELIST))
        
        range_conditions = []
        for metric, (min_val, max_val) in cls.METRIC_RANGES.items():
            condition = (
                (F.col("metric") == metric) & 
                (F.col("value") >= min_val) & 
                (F.col("value") <= max_val)
            )
            range_conditions.append(condition)
        
        if range_conditions:
            combined_condition = range_conditions[0]
            for condition in range_conditions[1:]:
                combined_condition = combined_condition | condition
            df_clean = df_clean.filter(combined_condition)
        
        df_clean = (df_clean
                   .withColumn("dq_passed", F.lit(True))
                   .withColumn("dq_timestamp", F.current_timestamp())
                   .withColumn("dq_rules_applied", F.array(
                       F.lit("null_check"),
                       F.lit("metric_whitelist"),
                       F.lit("range_validation")
                   )))
        
        return df_clean

class AnomalyDetector:
    """Enhanced anomaly detection with multiple algorithms."""
    
    def __init__(self, config: SparkJobConfig):
        self.config = config
    
    def detect_statistical_anomalies(self, df: DataFrame) -> DataFrame:
        """Detect anomalies using statistical methods (z-score, IQR)."""
        # Z-score based detection
        windowed_stats = (df
            .groupBy("site_id", "asset_id", "metric", F.window("ts", "5 minutes"))
            .agg(
                F.avg("value").alias("avg_val"),
                F.stddev_pop("value").alias("std_val"),
                F.expr("percentile_approx(value, 0.25)").alias("q1"),
                F.expr("percentile_approx(value, 0.75)").alias("q3"),
                F.count("*").alias("window_count")
            )
            .withColumn("iqr", F.col("q3") - F.col("q1"))
            .withColumn("iqr_lower", F.col("q1") - 1.5 * F.col("iqr"))
            .withColumn("iqr_upper", F.col("q3") + 1.5 * F.col("iqr"))
        )
        
        # Join with original data
        df_with_stats = (df
            .withWatermark("ts", self.config.watermark_delay)
            .join(windowed_stats,
                  (df.site_id == windowed_stats.site_id) &
                  (df.asset_id == windowed_stats.asset_id) &
                  (df.metric == windowed_stats.metric) &
                  (F.col("ts") >= F.col("window.start")) &
                  (F.col("ts") < F.col("window.end")),
                  "left")
            .drop(windowed_stats.site_id, windowed_stats.asset_id, windowed_stats.metric)
        )
        
        df_scored = (df_with_stats
            .withColumn("zscore", 
                F.when((F.col("std_val").isNull()) | (F.col("std_val") == 0), F.lit(0.0))
                .otherwise((F.col("value") - F.col("avg_val")) / F.col("std_val")))
            .withColumn("zscore_anomaly", F.abs(F.col("zscore")) > self.config.anomaly_threshold)
            .withColumn("iqr_anomaly", 
                (F.col("value") < F.col("iqr_lower")) | (F.col("value") > F.col("iqr_upper")))
            .withColumn("is_anomaly", F.col("zscore_anomaly") | F.col("iqr_anomaly"))
            .withColumn("anomaly_score", F.greatest(F.abs(F.col("zscore")), F.lit(0.0)))
            .withColumn("anomaly_type", 
                F.when(F.col("zscore_anomaly") & F.col("iqr_anomaly"), "both")
                .when(F.col("zscore_anomaly"), "statistical")
                .when(F.col("iqr_anomaly"), "outlier")
                .otherwise("none"))
        )
        
        return df_scored

class StreamingJobOrchestrator:
    """Main orchestrator for the streaming job."""
    
    def __init__(self, config: SparkJobConfig):
        self.config = config
        self.spark = EnhancedSparkSession.create()
        self.path_manager = S3PathManager(config.s3_prefix)
        self.snowflake_connector = SnowflakeConnector() if config.enable_snowflake else None
        self.azure_connector = AzureConnector(config) if config.enable_azure else None
        self.anomaly_detector = AnomalyDetector(config)
        self.dq_processor = DataQualityProcessor()
        
        # Initialize monitoring
        dd.init()
    
    def create_source_stream(self) -> DataFrame:
        """Create the source streaming DataFrame."""
        logger.info(f"Creating source stream from {self.config.kafka_broker}")
        
        df_raw = (self.spark.readStream
                 .format("kafka")
                 .option("kafka.bootstrap.servers", self.config.kafka_broker)
                 .option("subscribe", self.config.kafka_topic)
                 .option("startingOffsets", "latest")
                 .option("failOnDataLoss", "false")
                 .option("maxOffsetsPerTrigger", "10000")
                 .load())
        
        # Parse JSON and apply schema
        telemetry_schema = get_telemetry_schema()
        df_parsed = (df_raw
                    .selectExpr("CAST(value AS STRING) as json", "timestamp as kafka_timestamp")
                    .select(F.from_json("json", telemetry_schema).alias("data"), "kafka_timestamp")
                    .select("data.*", "kafka_timestamp")
                    .withColumn("ts", F.to_timestamp("ts"))
                    .withColumn("processing_time", F.current_timestamp())
                    .withColumn("date", F.date_format("ts", "yyyy-MM-dd"))
                    .withColumn("hour", F.hour("ts")))
        
        return df_parsed
    
    def create_sinks(self, df_processed: DataFrame) -> list[StreamingQuery]:
        """Create multiple output sinks."""
        queries = []
        
        bronze_query = (df_processed
            .writeStream
            .format("delta" if self.config.enable_azure else "parquet")
            .option("path", self.path_manager.raw_path)
            .option("checkpointLocation", f"{self.config.checkpoint_location}/bronze")
            .partitionBy("date", "site_id", "metric")
            .outputMode("append")
            .trigger(processingTime=self.config.batch_interval)
            .start())
        queries.append(bronze_query)
        
        silver_cols = [
            "ts", "site_id", "asset_id", "metric", "value", "unit", "quality",
            "avg_val", "std_val", "zscore", "anomaly_score", "is_anomaly", 
            "anomaly_type", "dq_passed", "processing_time", "date", "hour"
        ]
        
        silver_query = (df_processed.select(*silver_cols)
            .writeStream
            .format("delta" if self.config.enable_azure else "parquet")
            .option("path", self.path_manager.curated_path)
            .option("checkpointLocation", f"{self.config.checkpoint_location}/silver")
            .partitionBy("date", "site_id", "metric")
            .outputMode("append")
            .trigger(processingTime=self.config.batch_interval)
            .start())
        queries.append(silver_query)
        
        gold_query = (df_processed
            .filter(F.col("is_anomaly") == True)
            .select(*silver_cols)
            .writeStream
            .format("delta" if self.config.enable_azure else "parquet")
            .option("path", self.path_manager.anomalies_path)
            .option("checkpointLocation", f"{self.config.checkpoint_location}/gold")
            .partitionBy("date", "site_id", "metric")
            .outputMode("append")
            .trigger(processingTime=self.config.batch_interval)
            .start())
        queries.append(gold_query)
        
        return queries
    
    def create_monitoring_sink(self, df_processed: DataFrame) -> StreamingQuery:
        """Create monitoring and metrics sink."""
        def foreach_batch_func(batch_df: DataFrame, batch_id: int):
            try:
                if batch_df.count() == 0:
                    return
                
                # Collect metrics
                total_records = batch_df.count()
                anomaly_count = batch_df.filter(F.col("is_anomaly") == True).count()
                dq_failures = batch_df.filter(F.col("dq_passed") == False).count()
                
                # Site-level metrics
                site_metrics = (batch_df
                    .groupBy("site_id", "metric")
                    .agg(
                        F.count("*").alias("record_count"),
                        F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
                        F.avg("value").alias("avg_value")
                    )
                    .collect())
                
                # Send to DataDog
                dd.incr("pipeline.spark.microbatch.records", value=total_records)
                dd.incr("pipeline.anomalies.detected", value=anomaly_count)
                dd.incr("pipeline.dq.failures", value=dq_failures)
                dd.gauge("pipeline.anomaly.rate", anomaly_count / total_records if total_records > 0 else 0)
                
                for row in site_metrics:
                    tags = [f"site:{row.site_id}", f"metric:{row.metric}"]
                    dd.incr("pipeline.records.by_site", value=row.record_count, tags=tags)
                    dd.gauge("pipeline.avg_value.by_site", row.avg_value, tags=tags)
                
                if self.snowflake_connector:
                    self.snowflake_connector.write_batch(batch_df, "CURATED_TELEMETRY")
                    
                    anomaly_df = batch_df.filter(F.col("is_anomaly") == True)
                    if anomaly_df.count() > 0:
                        self.snowflake_connector.write_batch(anomaly_df, "ANOMALY_EVENTS")
                
                if self.azure_connector:
                    self.azure_connector.write_to_synapse(batch_df)
                
                logger.info(f"Batch {batch_id}: {total_records} records, {anomaly_count} anomalies")
                
            except Exception as e:
                logger.error(f"Error in foreach_batch_func: {e}")
                dd.incr("pipeline.errors.batch_processing")
        
        return (df_processed
                .writeStream
                .foreachBatch(foreach_batch_func)
                .option("checkpointLocation", f"{self.config.checkpoint_location}/monitoring")
                .outputMode("update")
                .trigger(processingTime=self.config.batch_interval)
                .start())
    
    def run(self):
        """Run the complete streaming pipeline."""
        logger.info("Starting PetroTrace streaming pipeline")
        
        try:
            # Create source stream
            df_source = self.create_source_stream()
            
            # Apply data quality checks
            df_clean = self.dq_processor.apply_quality_checks(df_source)
            
            # Apply anomaly detection
            df_processed = self.anomaly_detector.detect_statistical_anomalies(df_clean)
            
            # Create output sinks
            sink_queries = self.create_sinks(df_processed)
            monitoring_query = self.create_monitoring_sink(df_processed)
            
            all_queries = sink_queries + [monitoring_query]
            
            logger.info(f"Started {len(all_queries)} streaming queries")
            
            # Wait for termination
            self.spark.streams.awaitAnyTermination()
            
        except Exception as e:
            logger.error(f"Error in streaming pipeline: {e}")
            raise
        finally:
            logger.info("Stopping streaming pipeline")

def parse_args():
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(description="PetroTrace Streaming Job")
    parser.add_argument("--kafka-broker", default=os.getenv("KAFKA_BROKER", "localhost:9092"))
    parser.add_argument("--kafka-topic", default=os.getenv("KAFKA_TOPIC", "telemetry.raw"))
    parser.add_argument("--s3-prefix", default=os.getenv("S3_PREFIX", "s3a://"))
    parser.add_argument("--enable-snowflake", action="store_true")
    parser.add_argument("--enable-azure", action="store_true")
    return parser.parse_args()

def main():
    """Main entry point."""
    args = parse_args()
    
    # Update config with CLI args
    config = SparkJobConfig()
    config.kafka_broker = args.kafka_broker
    config.kafka_topic = args.kafka_topic
    config.s3_prefix = args.s3_prefix
    config.enable_snowflake = args.enable_snowflake
    config.enable_azure = args.enable_azure
    
    # Create and run orchestrator
    orchestrator = StreamingJobOrchestrator(config)
    orchestrator.run()

if __name__ == "__main__":
    main()
