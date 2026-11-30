package dev.ptt.pipeline

import com.typesafe.scalalogging.LazyLogging
import dev.ptt.pipeline.ledger.MetadataLedger
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.functions.*
import org.apache.spark.sql.types.*

import scala.util.Using

object PrimeTimeTravelers extends LazyLogging:

  private val schema = StructType(
    Seq(
      StructField("VendorID", LongType, nullable = false),
      StructField("tpep_pickup_datetime", TimestampType, nullable = false),
      StructField("tpep_dropoff_datetime", TimestampType, nullable = false),
      StructField("passenger_count", IntegerType, nullable = false),
      StructField("trip_distance", DoubleType, nullable = false),
      StructField("pickup_longitude", DoubleType, nullable = false),
      StructField("pickup_latitude", DoubleType, nullable = false),
      StructField("RateCodeID", IntegerType, nullable = false),
      StructField("Store_and_fwd_flag", StringType, nullable = false),
      StructField("dropoff_longitude", DoubleType, nullable = false),
      StructField("dropoff_latitude", DoubleType, nullable = false),
      StructField("payment_type", StringType, nullable = false),
      StructField("fare_amount", DoubleType, nullable = false),
      StructField("extra", DoubleType, nullable = false),
      StructField("mta_tax", DoubleType, nullable = false),
      StructField("tip_amount", DoubleType, nullable = false),
      StructField("tolls_amount", DoubleType, nullable = false),
      StructField("improvement_surcharge", DoubleType, nullable = false),
      StructField("total_amount", DoubleType, nullable = false),
    ),
  )

  private val DataDirectory = "/opt/app/input"
  private val MetadataDbPath = "/opt/app/data/sqlite.db"

  def main(args: Array[String]): Unit =
    Using.resource(MetadataLedger(MetadataDbPath)): db =>
      Using.resource(SparkSession.builder().appName("prime-time-travelers").getOrCreate()): spark =>
        val df = spark.readStream
          .format("csv")
          .option("latestFirst", "true")
          .option("header", "true")
          .schema(schema)
          .load(DataDirectory)
          .withColumn("filename", input_file_name())

        val query = df.writeStream
          .foreachBatch: (batchDf: DataFrame, batchId: Long) =>
            processBatch(batchDf, batchId, db)
          .start()

        query.awaitTermination()

  private[pipeline] def processBatch(batchDf: DataFrame, batchId: Long, db: MetadataLedger): Unit =
    logger.info(s"Processing batch #$batchId")

    val processedFiles = db.listAll()
    val notAlreadyProcessed =
      if processedFiles.isEmpty then batchDf
      else
        batchDf
          .filter(!col("filename").isin(processedFiles*))

    val fileNames = notAlreadyProcessed.select("filename").distinct().collect().map(_.getString(0)).toSeq
    val currentBuckets = db.currentBuckets()

    val newestBuckets = transform(notAlreadyProcessed)
      .collect()
      .foldLeft(currentBuckets): (acc, row) =>
        val key = row.getAs[String]("label")
        val value = row.getAs[Long]("count")

        acc.updated(key, acc.getOrElse(key, 0L) + value)

    db.conclude(
      batchId,
      fileNames,
      newestBuckets,
    )

    logger.info(s"Batch #$batchId concluded with ${fileNames.size} processed files, and final results: $newestBuckets")

  private[pipeline] def transform(batchDf: DataFrame): DataFrame =
    batchDf
      .filter(col("passenger_count") === 1)
      .withColumn("has_prime_miles", x(col("trip_distance")))
      .filter(col("has_prime_miles"))
      .withColumn("hour", hour(col("tpep_pickup_datetime")))
      .withColumn(
        "label",
        when(col("hour").between(4, 10), "MORNING")
          .when(col("hour").between(11, 13), "LUNCH")
          .when(col("hour").between(14, 17), "AFTERNOON")
          .when(col("hour").between(18, 22), "EVENING")
          .otherwise("NIGHT"),
      )
      .select("label")
      .groupBy("label")
      .agg(count("*").as("count"))

  private val y: UDF1[Double, Boolean] = (miles: Double) => BigInt(miles.toString.replace(".", "")).isProbablePrime(100)
  private val x = udf(y, BooleanType)
