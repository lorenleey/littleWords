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
    
    
def scala_silver(stage):
    """Run JVM Silver in a separate application; Python must release its executors first."""
    host=os.getenv('SPARK_DRIVER_HOST','driver')
    cmd=['spark-submit','--class','littlewords.SilverJob','--master',os.getenv('SPARK_MASTER_URL','spark://master:7077'),
         '--deploy-mode','client','--driver-memory','2g','--executor-memory','2g','--executor-cores','1',
         '--total-executor-cores','3']
    configs={'spark.driver.host':host,'spark.driver.bindAddress':'0.0.0.0','spark.executor.instances':'3',
        'spark.dynamicAllocation.enabled':'false','spark.scheduler.minRegisteredResourcesRatio':'1.0',
        'spark.scheduler.maxRegisteredResourcesWaitingTime':'60s','spark.default.parallelism':'6',
        'spark.sql.shuffle.partitions':'6','spark.sql.adaptive.coalescePartitions.enabled':'false',
        'spark.databricks.delta.snapshotPartitions':'6','spark.sql.session.timeZone':'UTC',
        'spark.sql.extensions':'io.delta.sql.DeltaSparkSessionExtension',
        'spark.sql.catalog.spark_catalog':'org.apache.spark.sql.delta.catalog.DeltaCatalog'}
    for k,v in configs.items(): cmd+=['--conf',f'{k}={v}']
    cmd+=['/app/lib/little-words-scala.jar',stage,str(ROOT),manifest()['mode']]
    subprocess.run(cmd,check=True)
    
    
def gold(spark):
    require(spark,'silver/senses','silver/frequency')
    senses=read(spark,'silver/senses'); freq=read(spark,'silver/frequency')
    # Keep every distinct sense in Silver. Gold lists up to 5 glosses for display.
    lex=(senses.groupBy('word','pos','upos','lemma_key').agg(F.count('*').alias('sense_count'),F.slice(F.sort_array(F.collect_set('gloss')),1,5).alias('definitions'),F.sort_array(F.array_distinct(F.flatten(F.collect_list('topics')))).alias('topics'))
        .join(freq,['lemma_key','upos'],'left'))
    save(lex,'gold/lexicon')
    lex=read(spark,'gold/lexicon')
    save(lex.groupBy('upos').agg(F.count('*').alias('entries'),F.sum('sense_count').alias('senses'),F.count('rank').alias('frequency_matches')),'gold/pos_stats')
    # Explicit frequency-derived bands, not certified CEFR difficulty.
    bands=lex.withColumn('frequency_band',F.when(F.col('rank').isNull(),'unknown').when(F.col('rank')<=2000,'common').when(F.col('rank')<=10000,'intermediate frequency').otherwise('less frequent'))
    save(bands.groupBy('frequency_band').count(),'gold/frequency_bands')
    # Datamart 2: one row per POS, frequency band and CEFR estimate (unknown retained).
    vocab=(bands.withColumn('cefr_group',F.when(F.upper(F.trim('cefr')).isin('A1','A2','B1','B2','C1','C2'),F.upper(F.trim('cefr'))).otherwise('unknown'))
        .groupBy('upos','frequency_band','cefr_group').agg(F.count('*').alias('entries'),F.sum('sense_count').alias('senses'),F.count('rank').alias('frequency_matches'),F.min('rank').alias('best_rank')))
    save(vocab,'gold/vocabulary_analytics')
    # Simple transparent topic heuristic; not a trained classifier or verified ontology.
    text=F.lower(F.concat_ws(' ',F.concat_ws(' ','definitions'),F.concat_ws(' ','topics')))
    game=(lex.filter((F.col('upos')=='NOUN') & F.col('word').rlike('^[A-Za-z]{3,10}$'))
        .withColumn('theme',F.when(text.rlike(r'\b(animal|mammal|bird|fish|reptile|insect|rodent)\b'),'Animals').when(text.rlike(r'\b(fruit|food|vegetable|meal|edible)\b'),'Food').when(text.rlike(r'\b(planet|star|astronomy|celestial|galaxy)\b'),'Space').otherwise('Mixed'))
        .select('word','theme','rank').withColumn('word',F.lower('word')).groupBy('word','theme').agg(F.min('rank').alias('rank')))
    save(game,'gold/game_words')
    report={'lexicon_entries':lex.count(),'frequency_matches':lex.filter('rank is not null').count(),'distinct_words':lex.select('word').distinct().count(),'game_candidates':game.count(),'checked_at':utcnow()}
    atomic_json(ROOT/'reports'/'gold.json',report); print(json.dumps(report,indent=2))


def ingest_events(spark):
    """Incrementally ingest all currently available files; persist Spark offsets."""
    init_dirs(); mode=manifest()['mode']
    # text streaming preserves the exact privacy-filtered envelope for audit.
    source=(spark.readStream.format('text').option('maxFilesPerTrigger',100).load(path('incoming/events'))
        .withColumnRenamed('value','raw_json').withColumn('source_file',F.input_file_name()).withColumn('ingested_at',F.current_timestamp()))
    if not exists(spark,'bronze/events'):
        schema=T.StructType([T.StructField('raw_json',S),T.StructField('source_file',S),T.StructField('ingested_at',T.TimestampType())])
        spark.createDataFrame([],schema).write.format('delta').mode('errorifexists').save(path('bronze/events'))
    query=(source.writeStream.format('delta').outputMode('append').option('checkpointLocation',path('state/events-checkpoint')).trigger(availableNow=True).start(path('bronze/events')))
    query.awaitTermination()


def gold_events(spark):
    mode=manifest()['mode']; raw=read(spark,'bronze/events')
    ev=read(spark,'silver/events')
    activity=ev.groupBy(F.window('event_at','5 minutes').alias('w')).agg(F.count('*').alias('events'),F.sum(F.when(F.col('event_type')=='new',1).otherwise(0)).alias('new_pages'),F.sum(F.when(F.col('bot')==True,1).otherwise(0)).alias('bot_events')).select(F.col('w.start').alias('window_start'),F.col('w.end').alias('window_end'),'events','new_pages','bot_events')
    save(activity,'gold/activity')
    save(ev.groupBy('title').agg(F.count('*').alias('count'),F.sum(F.when(F.col('bot')==True,1).otherwise(0)).alias('bot_events'),F.sum(F.when(F.col('event_type')=='new',1).otherwise(0)).alias('new_pages')),'gold/edited_pages')
    report={'bronze_events':raw.count(),'unique_events':ev.count(),'rejected_events':read(spark,'silver/event_rejects').count(),'checked_at':utcnow(),'mode':mode}
    report['duplicate_events']=report['bronze_events']-report['unique_events']-report['rejected_events']
    atomic_json(ROOT/'reports'/'live.json',report); print(json.dumps(report,indent=2))


def verify(spark):
    require(spark,'bronze/dictionary','bronze/frequency','silver/senses','silver/frequency','gold/lexicon','gold/pos_stats','gold/game_words','gold/vocabulary_analytics','gold/quality_summary','gold/quality_reasons')
    s=read(spark,'silver/senses'); lex=read(spark,'gold/lexicon'); f=read(spark,'silver/frequency')
    n=s.count(); checks={'sense_ids_unique':s.select('sense_id').distinct().count()==n,'nonempty_senses':n>0,'no_empty_gloss':s.filter(F.col('gloss').isNull()|(F.length('gloss')==0)).count()==0,'frequency_keys_unique':f.select('lemma_key','upos').distinct().count()==f.count(),'gold_reconciles':lex.agg(F.sum('sense_count')).first()[0]==n,'gold_keys_unique':lex.select('word','pos').distinct().count()==lex.count(),'bronze_count_matches_manifest':read(spark,'bronze/dictionary').count()==manifest()['dictionary']['records']}
    checks['vocabulary_mart_reconciles']=read(spark,'gold/vocabulary_analytics').agg(F.sum('entries')).first()[0]==lex.count()
    quality=read(spark,'gold/quality_summary'); checks['quality_units_reconcile']=quality.filter(F.col('bronze_rows')!=F.col('retained_before_dedup')+F.col('rejected_rows')).count()==0
    if exists(spark,'silver/events'):
        ev=read(spark,'silver/events'); checks['event_ids_unique']=ev.count()==ev.select('event_id').distinct().count(); checks['activity_reconciles']=(read(spark,'gold/activity').agg(F.sum('events')).first()[0] or 0)==ev.count(); checks['edited_pages_reconcile']=(read(spark,'gold/edited_pages').agg(F.sum('count')).first()[0] or 0)==ev.count()
    if manifest()['mode']=='demo' and manifest()['dictionary']['records']==40:
        checks['fixture_expected_senses']=n==33
        checks['fixture_expected_lexicon_entries']=lex.count()==31
        checks['fixture_expected_frequency_keys']=f.count()==31
        checks['fixture_expected_duplicate_senses']=json.loads((ROOT/'reports'/'silver.json').read_text())['duplicate_senses_removed']==2
    result={'checked_at':utcnow(),'mode':manifest()['mode'],'checks':checks,'pass':all(checks.values())}
    atomic_json(ROOT/'reports'/'verification.json',result); print(json.dumps(result,indent=2))
    if not result['pass']: raise RuntimeError('Verification failed. Inspect reports.')


def run_spark(name, action):
    # Use a subprocess so every Spark application (including its Py4J JVM) exits
    # before the next one starts. Only one driver requests the three cores at once.
    subprocess.run([os.sys.executable,__file__,'_spark',name,*action],check=True)    
    
def main():
    p=argparse.ArgumentParser();p.add_argument('stage',choices=['bronze','silver','gold','publish','live','verify','audit','questions','all','watch','_spark']);p.add_argument('internal',nargs='?');p.add_argument('--interval',type=int,default=60);p.add_argument('--export-limit',type=int,default=50000);a=p.parse_args()
    if a.interval<10 or a.export_limit<1: p.error('interval >=10; export limit >=1')
    init_dirs(); manifest()
    from publish import publish_dictionary, publish_activity
    from analytics import bronze_audit, build_quality, business_questions
    def spark_stage(name):
        run_spark(name,['--export-limit',str(a.export_limit)])
    def live_cycle():
        spark_stage('ingest_events'); scala_silver('events'); spark_stage('gold_events')
    try:
        if a.stage=='_spark':
            spark=session(a.internal)
            try:
                if a.internal=='publish': publish_dictionary(spark,a.export_limit);publish_activity(spark)
                elif a.internal=='gold': gold(spark);build_quality(spark)
                elif a.internal=='gold_events': gold_events(spark);publish_activity(spark)
                elif a.internal=='audit': bronze_audit(spark)
                elif a.internal=='questions': business_questions(spark)
                elif a.internal in ('bronze','verify','ingest_events'): globals()[a.internal](spark)
                else: raise ValueError('Unknown internal stage')
            finally: spark.stop()
        elif a.stage=='silver': scala_silver('historical')
        elif a.stage=='live': live_cycle()
        elif a.stage=='all':
            spark_stage('bronze');spark_stage('audit');scala_silver('historical');spark_stage('gold');live_cycle();spark_stage('verify');spark_stage('questions');spark_stage('publish')
        elif a.stage=='watch':
            while True:
                atomic_json(ROOT/'state'/'orchestrator.json',{'status':'running','updated_at':utcnow()})
                live_cycle()
                atomic_json(ROOT/'state'/'orchestrator.json',{'status':'ok','updated_at':utcnow(),'interval_seconds':a.interval})
                time.sleep(a.interval)
        else: spark_stage(a.stage)
    except Exception as e:
        atomic_json(ROOT/'reports'/'last_error.json',{'stage':a.stage,'at':utcnow(),'error':str(e)[:2000]}); traceback.print_exc();raise

if __name__=='__main__': main()