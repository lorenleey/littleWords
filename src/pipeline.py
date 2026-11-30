"""Medallion stages. Historical rebuilds are deterministic; live source is incremental."""
import argparse
import json
import time
import traceback
import os
import subprocess
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import functions as F, types as T, Window
from delta.tables import DeltaTable
from common import ROOT, atomic_json, init_dirs, utcnow
from spark_session import session

S=T.StringType(); L=T.LongType(); B=T.BooleanType()


def path(name): return str(ROOT/name)
def exists(spark,name): return DeltaTable.isDeltaTable(spark,path(name))
def read(spark,name): return spark.read.format('delta').load(path(name))
def save(df,name): df.write.format('delta').mode('overwrite').option('overwriteSchema','true').save(path(name))
def require(spark,*names):
    for n in names:
        if not exists(spark,n): raise RuntimeError(f'Missing {n}. Run previous phase.')
def manifest(): return json.loads((ROOT/'raw'/'manifest.json').read_text())


def bronze(spark):
    m=manifest()
    raw=(spark.read.text(path('raw/dictionary')).withColumnRenamed('value','raw_json')
        .withColumn('source_file',F.input_file_name()).withColumn('record_hash',F.sha2('raw_json',256))
        .withColumn('ingested_at',F.current_timestamp()).withColumn('mode',F.lit(m['mode'])))
    save(raw.repartition(6),'bronze/dictionary')
    freq=(spark.read.option('header',True).option('multiLine',True).option('escape','"').csv(path('raw/frequency.csv'))
        .withColumn('source_file',F.input_file_name()).withColumn('ingested_at',F.current_timestamp()).withColumn('mode',F.lit(m['mode'])))
    save(freq.repartition(6),'bronze/frequency')
    report={'dictionary_rows':read(spark,'bronze/dictionary').count(),'frequency_rows':read(spark,'bronze/frequency').count(),'mode':m['mode'],'checked_at':utcnow()}
    atomic_json(ROOT/'reports'/'bronze.json',report); print(json.dumps(report,indent=2))
    if report['dictionary_rows']!=m['dictionary']['records'] or report['frequency_rows']!=m['frequency']['records']:
        raise RuntimeError('Bronze row counts do not match input manifest.')