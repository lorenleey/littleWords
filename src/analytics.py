"""PySpark Bronze audit, Gold quality datamart and four Spark SQL questions."""
import json
from pathlib import Path
from pyspark.sql import functions as F, types as T
from common import ROOT, atomic_json, utcnow


def bronze_audit(spark):
    from pipeline import read
    raw=read(spark,'bronze/dictionary')
    schema='word STRING, lang_code STRING, pos STRING, senses ARRAY<STRUCT<glosses:ARRAY<STRING>,raw_glosses:ARRAY<STRING>,tags:ARRAY<STRING>>>, _corrupt_record STRING'
    p=raw.withColumn('p',F.from_json('raw_json',schema,{'mode':'PERMISSIVE','columnNameOfCorruptRecord':'_corrupt_record'}))
    def cnt(cond): return F.sum(F.when(cond,1).otherwise(0))
    row=p.agg(F.count('*').alias('rows'),cnt(F.col('p').isNull()|F.col('p._corrupt_record').isNotNull()).alias('invalid_json'),cnt(F.coalesce(F.col('p.lang_code'),F.lit(''))!='en').alias('not_english_or_missing_lang'),cnt(F.col('p.word').isNull()|(F.length(F.trim('p.word'))==0)).alias('missing_word'),cnt(F.col('p.pos').isNull()|(F.length(F.trim('p.pos'))==0)).alias('missing_pos'),cnt(F.col('p.senses').isNull()|(F.size('p.senses')==0)).alias('missing_senses'),(F.count('*')-F.countDistinct('record_hash')).alias('exact_raw_duplicates')).first().asDict()
    freq=read(spark,'bronze/frequency')
    f=freq.agg(F.count('*').alias('rows'),cnt(F.col('lemma').isNull()|(F.length(F.trim('lemma'))==0)).alias('missing_lemma'),cnt(F.expr('try_cast(frequency_rank as bigint)').isNull()|(F.expr('try_cast(frequency_rank as bigint)')<1)).alias('invalid_rank'),cnt(F.expr('try_cast(frequency_count as bigint)').isNull()|(F.expr('try_cast(frequency_count as bigint)')<0)).alias('invalid_count')).first().asDict()
    report={'dictionary':row,'frequency':f,'note':'Flags overlap; not additive. Raw duplicates differ from normalized sense duplicates.','checked_at':utcnow()}
    atomic_json(ROOT/'reports'/'bronze_audit.json',report);print(json.dumps(report,indent=2))


def build_quality(spark):
    from pipeline import save
    m=json.loads((ROOT/'reports'/'silver.json').read_text())
    # Units must never be mixed: input dictionary entries, senses, frequency rows.
    rows=[('dictionary_entries',m['dictionary_rows'],m['discarded_dictionary_entries']),('frequency_rows',m['frequency_rows'],m['frequency_rejects'])]
    quality=spark.createDataFrame(rows,'unit STRING, bronze_rows LONG, rejected_rows LONG').withColumn('retained_before_dedup',F.col('bronze_rows')-F.col('rejected_rows')).withColumn('rejected_pct',F.when(F.col('bronze_rows')>0,F.round(100.0*F.col('rejected_rows')/F.col('bronze_rows'),2)))
    save(quality,'gold/quality_summary')
    from pipeline import read
    rejects=read(spark,'silver/dictionary_rejects').select(F.concat(F.lit('dictionary_'),F.col('level')).alias('unit'),'reason').unionByName(read(spark,'silver/frequency_rejects').select(F.lit('frequency_rows').alias('unit'),'reason'))
    save(rejects.groupBy('unit','reason').count(),'gold/quality_reasons')


def business_questions(spark):
    from pipeline import read, require
    names={'dm_lexical_explorer':'gold/lexicon','dm_vocabulary_analytics':'gold/vocabulary_analytics','dm_wiktionary_activity':'gold/edited_pages','dm_quality_summary':'gold/quality_summary','dm_quality_reasons':'gold/quality_reasons'}
    require(spark,*names.values())
    for view,table in names.items(): read(spark,table).createOrReplaceTempView(view)
    results={}
    for file in sorted(Path('/app/sql').glob('q*.sql')):
        print('\n'+file.name+'\n'+file.read_text())
        df=spark.sql(file.read_text());df.show(100,truncate=False)
        results[file.stem]=[json.loads(r) for r in df.toJSON().collect()]
    atomic_json(ROOT/'reports'/'business_questions.json',{'checked_at':utcnow(),'results':results})
