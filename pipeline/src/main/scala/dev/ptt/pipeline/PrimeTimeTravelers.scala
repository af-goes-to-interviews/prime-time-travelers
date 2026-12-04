package dev.ptt.pipeline

import com.typesafe.scalalogging.LazyLogging
import dev.ptt.pipeline.domain.Label
import dev.ptt.pipeline.domain.Label.*
import dev.ptt.pipeline.domain.Schemas.*
import dev.ptt.pipeline.ledger.MetadataLedger
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.*
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.types.*

import scala.util.Using

object PrimeTimeTravelers extends LazyLogging:

  private val DataDirectory = "/opt/app/input"
  private val MetadataDbPath = "/opt/app/data/sqlite.db"
  private val CheckpointsDirectory = "/opt/app/checkpoints"

  def main(args: Array[String]): Unit =
    Using.resource(MetadataLedger(MetadataDbPath)): db =>
      Using.resource(SparkSession.builder().appName("prime-time-travelers").getOrCreate()): spark =>
        val query = startStream(spark, DataDirectory, CheckpointsDirectory, db, publishToCloud)
        query.awaitTermination()

  private[pipeline] def startStream(
      spark: SparkSession,
      inputDir: String,
      checkpointsDir: String,
      db: MetadataLedger,
      publish: DataFrame => Unit,
  ): StreamingQuery =
    val df = spark.readStream
      .format("csv")
      .option("latestFirst", "true")
      .option("header", "true")
      .schema(csvSchema)
      .load(inputDir)
      .withColumn("filename", input_file_name())

    df.writeStream
      .foreachBatch: (batchDf: DataFrame, batchId: Long) =>
        val (snapshot, batchResult) = process(spark, batchDf, batchId, db)
        publish(snapshot)
        conclude(db, batchResult)
      .option("checkpointLocation", checkpointsDir)
      .start()

  private def publishToCloud(df: DataFrame): Unit =
    if sys.env.get("PTT_FAIL_PUBLISH").contains("true") then throw RuntimeException("Simulated publishing failure")

    df.write
      .format("bigquery")
      .option("project", "prime-time-travelers")
      .option("parentProject", "prime-time-travelers")
      .option("writeMethod", "direct")
      .mode("overwrite")
      .save("prime-time-travelers:prime_time_travelers.buckets")

    logger.info("Published to BigQuery.")

  private def conclude(db: MetadataLedger, batchResult: BatchResult): Unit =
    db.conclude(
      batchResult.batchId,
      batchResult.processedFiles,
      batchResult.buckets,
    )
    logger.info(s"Persisted metadata for batch #${batchResult.batchId}.")

  private[pipeline] def process(
      spark: SparkSession,
      batchDf: DataFrame,
      batchId: Long,
      db: MetadataLedger,
  ): (DataFrame, BatchResult) =
    logger.info(s"Processing batch #$batchId")

    val processedFiles = db.listAll()
    val notAlreadyProcessed =
      if processedFiles.isEmpty then batchDf
      else
        batchDf
          .filter(!col("filename").isin(processedFiles*))

    val df = enrich(spark, db, transform(notAlreadyProcessed))

    val newestBuckets =
      df.select("label", "count").collect().map(row => row.getString(0) -> row.getLong(1)).toMap
    val fileNames = notAlreadyProcessed.select("filename").distinct().collect().map(_.getString(0)).toSeq

    logger.info(s"Batch #$batchId results: ${fileNames.size} processed files, and updated buckets: $newestBuckets")

    (df, BatchResult(batchId, fileNames, newestBuckets))

  private[pipeline] def enrich(spark: SparkSession, db: MetadataLedger, batchDf: DataFrame): DataFrame =
    val currentBuckets = Label.defaultCountMap ++ db.currentBuckets()
    val currentBucketsDf = spark.createDataFrame(
      spark.sparkContext.parallelize(currentBuckets.toSeq.map((k, v) => Row(k, v))),
      bucketsSchema,
    )

    val df = currentBucketsDf
      .as("a")
      .join(batchDf.as("b"), "label", "left")
      .withColumn("total", col("a.count") + coalesce(col("b.count"), lit(0)))
      .select(col("label"), col("total").as("count"))

    val window = Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    df.withColumn("pct", round(col("count") / sum("count").over(window) * 100.0, 2))

  private[pipeline] def transform(batchDf: DataFrame): DataFrame =
    batchDf
      .filter(col("passenger_count") === 1)
      .withColumn("has_prime_miles", isPrimeDistanceUdf(col("trip_distance")))
      .filter(col("has_prime_miles"))
      .withColumn("hour", hour(col("tpep_pickup_datetime")))
      .withColumn(
        "label",
        when(col("hour").between(4, 10), Morning.desc)
          .when(col("hour").between(11, 13), Lunch.desc)
          .when(col("hour").between(14, 17), Afternoon.desc)
          .when(col("hour").between(18, 22), Evening.desc)
          .otherwise(Night.desc),
      )
      .select("label")
      .groupBy("label")
      .agg(count("*").as("count"))

  private val fIsPrimeDistanceUdf: UDF1[Double, Boolean] = (miles: Double) =>
    BigInt(miles.toString.replace(".", "")).isProbablePrime(100)
  private val isPrimeDistanceUdf = udf(fIsPrimeDistanceUdf, BooleanType)

  private[pipeline] case class BatchResult(batchId: Long, processedFiles: Seq[String], buckets: Map[String, Long])
