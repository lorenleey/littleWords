package littlewords

import org.apache.spark.sql.{Dataset, SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types._
import org.apache.spark.TaskContext
import java.sql.Timestamp
import java.time.Instant
import java.text.Normalizer
import java.util.Locale
import java.net.InetAddress
import java.nio.file.{Files, Paths, StandardCopyOption}
import java.nio.charset.StandardCharsets.UTF_8
import scala.util.Try

// Explicit contracts: nullable source fields use Option; nested lists are typed.
case class SenseRaw(glosses: Option[Seq[String]], raw_glosses: Option[Seq[String]], tags: Option[Seq[String]], topics: Option[Seq[String]])
case class DictionaryRaw(word: Option[String], lang_code: Option[String], pos: Option[String], etymology_number: Option[Long], senses: Option[Seq[SenseRaw]], _corrupt_record: Option[String])
case class DictionaryInput(raw_json: String, record_hash: String, source_file: String, p: Option[DictionaryRaw])
case class SenseSilver(word: String, pos: String, gloss: String, record_hash: String, source_file: String, sense_index: Int, etymology_number: Option[Long], tags: Seq[String], topics: Seq[String], upos: String, lemma_key: String)
case class DictionaryReject(record_hash: String, source_file: String, raw_json: String, reason: String, level: String, sense_index: Option[Int])
case class DictionaryOutcome(senses: Seq[SenseSilver], rejects: Seq[DictionaryReject], partition_id: Int, executor_host: String)
case class FrequencyInput(lemma: Option[String], pos: Option[String], frequency_rank: Option[String], frequency_count: Option[String], cefr_estimate: Option[String], lang: Option[String], source_file: String, ingested_at: Timestamp, mode: String)
case class FrequencySilver(lemma_key: String, upos: String, rank: Long, corpus_count: Long, cefr: Option[String])
case class FrequencyReject(lemma: Option[String], pos: Option[String], frequency_rank: Option[String], frequency_count: Option[String], cefr_estimate: Option[String], lang: Option[String], source_file: String, ingested_at: Timestamp, mode: String, reason: String)
case class EventPair(old: Option[Long], newValue: Option[Long])
case class EventPayload(wiki: Option[String], namespace: Option[Long], `type`: Option[String], title: Option[String], timestamp: Option[Long], bot: Option[Boolean], length: Option[EventPair], revision: Option[EventPair])
case class EventRaw(event_id: Option[String], received_at: Option[String], mode: Option[String], payload: Option[EventPayload], _corrupt_record: Option[String])
case class EventInput(raw_json: String, source_file: String, p: Option[EventRaw])
case class EventSilver(event_id: String, title: String, event_type: String, bot: Option[Boolean], received_at: Option[Timestamp], event_at: Timestamp, revision_id: Option[Long], byte_delta: Option[Long], source_file: String, raw_json: String)
case class EventReject(raw_json: String, source_file: String, reason: String)
case class PartitionEvidence(partition_id: Int, executor_host: String, rows: Long)

object SilverRules extends Serializable {
  private val posMap = Map("noun"->"NOUN","verb"->"VERB","adj"->"ADJ","adv"->"ADV","name"->"PROPN","pron"->"PRON","det"->"DET","num"->"NUM","prep"->"ADP","postp"->"ADP","conj"->"CONJ","intj"->"INTJ","article"->"DET","particle"->"PART","aux"->"AUX","punct"->"PUNCT","symbol"->"SYM")
  def norm(s: String): String = Normalizer.normalize(s, Normalizer.Form.NFC).trim
  def clean(s: Option[String]): Option[String] = s.flatMap(x => Option(x)).map(norm).filter(_.nonEmpty)
  def lower(s: String): String = s.toLowerCase(Locale.ROOT)
  def upper(s: String): String = s.toUpperCase(Locale.ROOT)
  def strings(s: Option[Seq[String]]): Seq[String] = s.getOrElse(Seq.empty).filter(_ != null).map(norm).filter(_.nonEmpty)
  def entryReason(x: DictionaryInput): Option[String] = x.p match {
    case None => Some("invalid_json")
    case Some(p) if p._corrupt_record.nonEmpty => Some("invalid_json")
    case Some(p) if !p.lang_code.contains("en") => Some("not_english")
    case Some(p) if clean(p.word).isEmpty => Some("missing_word")
    case Some(p) if clean(p.pos).isEmpty => Some("missing_pos")
    case Some(p) if p.senses.forall(_.isEmpty) => Some("missing_senses")
    case _ => None
  }
  def dictionary(x: DictionaryInput, partition: Int, host: String): DictionaryOutcome = {
    def reject(reason: String, level: String, index: Option[Int]) = DictionaryReject(x.record_hash,x.source_file,x.raw_json,reason,level,index)
    entryReason(x) match {
      case Some(reason) => DictionaryOutcome(Seq.empty,Seq(reject(reason,"entry",None)),partition,host)
      case None =>
        val p = x.p.get; val word = clean(p.word).get; val pos = lower(clean(p.pos).get)
        val results: Seq[Either[DictionaryReject,SenseSilver]] = p.senses.get.zipWithIndex.map { case (s,i) =>
          if (s == null) Left(reject("missing_gloss","sense",Some(i)))
          else {
            val glosses = strings(s.glosses); val gloss = (if (glosses.nonEmpty) glosses else strings(s.raw_glosses)).mkString(" / ")
            val tags = strings(s.tags); val topics = strings(s.topics)
            if (gloss.isEmpty) Left(reject("missing_gloss","sense",Some(i)))
            else if (tags.contains("no-gloss")) Left(reject("no_gloss_tag","sense",Some(i)))
            else Right(SenseSilver(word,pos,gloss,x.record_hash,x.source_file,i,p.etymology_number,tags,topics,posMap.getOrElse(pos,"X"),lower(word)))
          }
        }
        DictionaryOutcome(results.collect{case Right(s) => s},results.collect{case Left(r) => r},partition,host)
    }
  }
  def number(x: Option[String]): Option[Long] = clean(x).flatMap(v => Try(v.toLong).toOption)
  def frequencyReason(x: FrequencyInput): Option[String] = {
    if (!x.lang.contains("en")) Some("not_english")
    else if (clean(x.lemma).isEmpty) Some("missing_lemma")
    else if (clean(x.pos).isEmpty) Some("missing_pos")
    else if (!number(x.frequency_rank).exists(_ >= 1)) Some("invalid_rank")
    else if (!number(x.frequency_count).exists(_ >= 0)) Some("invalid_count")
    else None
  }
  def frequency(x: FrequencyInput): FrequencySilver = FrequencySilver(lower(clean(x.lemma).get),upper(clean(x.pos).get),number(x.frequency_rank).get,number(x.frequency_count).get,clean(x.cefr_estimate))
  def frequencyReject(x: FrequencyInput): FrequencyReject = FrequencyReject(x.lemma,x.pos,x.frequency_rank,x.frequency_count,x.cefr_estimate,x.lang,x.source_file,x.ingested_at,x.mode,frequencyReason(x).get)
  def eventReason(x: EventInput, mode: String): Option[String] = x.p match {
    case None => Some("invalid_json")
    case Some(p) if p._corrupt_record.nonEmpty => Some("invalid_json")
    case Some(p) if clean(p.event_id).isEmpty || p.payload.forall(y => !y.timestamp.exists(t => t > 0 && t <= 253402300799L) || clean(y.title).isEmpty) => Some("missing_or_invalid_key")
    case Some(p) if !p.mode.contains(mode) => Some("wrong_mode")
    case Some(p) if p.payload.exists(y => !y.wiki.contains("enwiktionary") || !y.namespace.contains(0L) || !y.`type`.exists(Set("edit","new").contains)) => Some("out_of_scope")
    case _ => None
  }
  def event(x: EventInput): EventSilver = {
    val p=x.p.get; val y=p.payload.get
    val delta=for (l <- y.length; n <- l.newValue; o <- l.old) yield n-o
    EventSilver(p.event_id.get,y.title.get,y.`type`.get,y.bot,p.received_at.flatMap(t=>Try(Timestamp.from(Instant.parse(t))).toOption),Timestamp.from(Instant.ofEpochSecond(y.timestamp.get)),y.revision.flatMap(_.newValue),delta,x.source_file,x.raw_json)
  }
}

object SilverJob {
  def save(df: Dataset[_], root: String, name: String): Unit = df.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(s"$root/$name")
  def report(root: String, name: String, json: String): Unit = {
    val dest=Paths.get(root,"reports",name+".json"); Files.createDirectories(dest.getParent)
    val tmp=dest.resolveSibling(dest.getFileName.toString+".tmp")
    Files.write(tmp,json.getBytes(UTF_8)); Files.move(tmp,dest,StandardCopyOption.REPLACE_EXISTING,StandardCopyOption.ATOMIC_MOVE)
    println(json)
  }
  def metrics(spark: SparkSession, root: String, name: String, values: (String,Long)*): Unit = {
    val fields=values.map{case(k,v)=>"\""+k+"\":"+v}.mkString(",")
    report(root,name,"{"+fields+",\"engine\":\"Scala Dataset[T]\",\"checked_at\":\""+Instant.now.toString+"\"}")
  }
  def historical(spark: SparkSession, root: String): Unit = {
    import spark.implicits._
    val raw=spark.read.format("delta").load(s"$root/bronze/dictionary")
    val dictionarySchema=EncodersHelper.dictionarySchema(spark)
    val inputs: Dataset[DictionaryInput]=raw.select(col("raw_json"),col("record_hash"),col("source_file"),from_json(col("raw_json"),dictionarySchema,Map("mode"->"PERMISSIVE","columnNameOfCorruptRecord"->"_corrupt_record")).as("p")).as[DictionaryInput].repartition(6)
    // Actual transform evidence: each output records the task partition + executor host.
    val outcomes: Dataset[DictionaryOutcome]=inputs.mapPartitions { rows =>
      val pid=TaskContext.getPartitionId(); val host=InetAddress.getLocalHost.getHostName
      rows.map(x=>SilverRules.dictionary(x,pid,host))
    }.persist()
    try {
      val n=outcomes.count()
      val evidence=outcomes.groupBy("partition_id","executor_host").agg(count(lit(1)).as("rows")).orderBy("partition_id","executor_host").toJSON.collect().mkString("[",",","]")
      report(root,"silver_partitions",s"""{"application_id":"${spark.sparkContext.applicationId}","requested_partitions":6,"actual_input_partitions":${inputs.rdd.getNumPartitions},"input_rows":$n,"nonempty_partitions":$evidence,"checked_at":"${Instant.now}"}""")
      val rejects: Dataset[DictionaryReject]=outcomes.flatMap(_.rejects)
      val valid: Dataset[SenseSilver]=outcomes.flatMap(_.senses)
      val validBefore=valid.count()
      val entryRejects=rejects.filter(_.level=="entry").count()
      val senseRejects=rejects.filter(_.level=="sense").count()
      val discardedEntries=outcomes.filter(_.senses.isEmpty).count()
      save(rejects,root,"silver/dictionary_rejects")
      val keyed=valid.withColumn("sense_id",sha2(to_json(struct(col("word"),col("pos"),col("etymology_number"),col("gloss"),sort_array(col("tags")).as("tags"),sort_array(col("topics")).as("topics"))),256))
      val w=Window.partitionBy("sense_id").orderBy("record_hash","source_file","sense_index")
      val senses=keyed.withColumn("_rn",row_number().over(w)).filter(col("_rn")===1).drop("_rn")
      save(senses,root,"silver/senses")
      val freqRaw=spark.read.format("delta").load(s"$root/bronze/frequency")
      val required=Set("lemma","pos","frequency_rank","frequency_count")
      require(required.subsetOf(freqRaw.columns.toSet),"Missing frequency headers")
      val freq=Seq("cefr_estimate","lang").foldLeft(freqRaw)((d,c)=>if(d.columns.contains(c)) d else d.withColumn(c,if(c=="lang") lit("en") else lit(null).cast(StringType)))
      val f: Dataset[FrequencyInput]=freq.select("lemma","pos","frequency_rank","frequency_count","cefr_estimate","lang","source_file","ingested_at","mode").as[FrequencyInput].repartition(6).persist()
      try {
        val rejected=f.filter(x=>SilverRules.frequencyReason(x).nonEmpty).map(SilverRules.frequencyReject)
        val clean=f.filter(x=>SilverRules.frequencyReason(x).isEmpty).map(SilverRules.frequency)
        save(rejected,root,"silver/frequency_rejects")
        val fw=Window.partitionBy("lemma_key","upos").orderBy(col("rank"),desc("corpus_count"),col("cefr").asc_nulls_last)
        val distinct=clean.withColumn("_rn",row_number().over(fw)).filter(col("_rn")===1).drop("_rn").as[FrequencySilver]
        save(distinct,root,"silver/frequency")
        val saved=spark.read.format("delta").load(s"$root/silver/senses").count()
        val fr=f.count(); val frej=rejected.count(); val fkeys=distinct.count()
        metrics(spark,root,"silver","dictionary_rows"->n,"entry_rejects"->entryRejects,"sense_rejects"->senseRejects,"discarded_dictionary_entries"->discardedEntries,"valid_senses_before_dedup"->validBefore,"valid_senses"->saved,"duplicate_senses_removed"->(validBefore-saved),"frequency_rows"->fr,"frequency_rejects"->frej,"frequency_keys"->fkeys,"frequency_duplicates_removed"->(fr-frej-fkeys))
        require(saved>0,"No valid senses")
      } finally f.unpersist()
    } finally outcomes.unpersist()
  }
  def events(spark: SparkSession, root: String, mode: String): Unit = {
    import spark.implicits._
    val raw=spark.read.format("delta").load(s"$root/bronze/events")
    val ds: Dataset[EventInput]=raw.select(col("raw_json"),col("source_file"),from_json(regexp_replace(col("raw_json"), 
    "\"new\"\\s*:", "\"newValue\":"),EncodersHelper.eventSchema(spark),Map("mode"->"PERMISSIVE","columnNameOfCorruptRecord"->"_corrupt_record")).as("p"))
    .as[EventInput].repartition(6).persist()
    try {
      val bad=ds.filter(x=>SilverRules.eventReason(x,mode).nonEmpty).map(x=>EventReject(x.raw_json,x.source_file,SilverRules.eventReason(x,mode).get))
      val good=ds.filter(x=>SilverRules.eventReason(x,mode).isEmpty).map(SilverRules.event)
      val w=Window.partitionBy("event_id").orderBy(col("received_at").asc_nulls_last,col("source_file"),col("raw_json"))
      save(bad,root,"silver/event_rejects")
      save(good.withColumn("_rn",row_number().over(w)).filter(col("_rn")===1).drop("_rn","raw_json"),root,"silver/events")
    } finally ds.unpersist()
  }
  def main(args: Array[String]): Unit = {
    require(args.length>=2,"usage: SilverJob historical|events /data [mode]")
    val spark=SparkSession.builder.appName("little-words-scala-silver-"+args(0)).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try { args(0) match {case "historical"=>historical(spark,args(1));case "events"=>events(spark,args(1),args(2));case x=>throw new IllegalArgumentException(x)} } finally spark.stop()
  }
}
object EncodersHelper {
  def dictionarySchema(spark: SparkSession): StructType = { import spark.implicits._; implicitly[org.apache.spark.sql.Encoder[DictionaryRaw]].schema }
  def eventSchema(spark: SparkSession): StructType = { import spark.implicits._; implicitly[org.apache.spark.sql.Encoder[EventRaw]].schema }
}

