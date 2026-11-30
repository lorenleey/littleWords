import os
from pyspark.sql import SparkSession


def session(name):
    host=os.getenv('SPARK_DRIVER_HOST','driver')
    spark=(SparkSession.builder.appName('little-words-'+name)
        .master(os.getenv('SPARK_MASTER_URL','spark://master:7077'))
        .config('spark.driver.host',host).config('spark.driver.bindAddress','0.0.0.0')
        .config('spark.driver.memory','2g').config('spark.driver.maxResultSize','512m').config('spark.executor.memory','2g')
        .config('spark.executor.cores','1').config('spark.cores.max','3')
        .config('spark.executor.instances','3').config('spark.dynamicAllocation.enabled','false')
        .config('spark.scheduler.minRegisteredResourcesRatio','1.0')
        .config('spark.scheduler.maxRegisteredResourcesWaitingTime','60s')
        .config('spark.default.parallelism','6').config('spark.sql.shuffle.partitions','6')
        .config('spark.sql.adaptive.coalescePartitions.enabled','false')
        .config('spark.databricks.delta.snapshotPartitions','6')
        .config('spark.sql.session.timeZone','UTC')
        .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
        .config('spark.pyspark.python','/usr/local/bin/python').config('spark.executorEnv.PYTHONPATH','/app/src')
        .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    return spark
