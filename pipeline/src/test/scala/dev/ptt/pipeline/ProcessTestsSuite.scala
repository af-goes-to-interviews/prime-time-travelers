package dev.ptt.pipeline

import dev.ptt.pipeline.PrimeTimeTravelers.BatchResult
import dev.ptt.pipeline.domain.Label.defaultCountMap
import dev.ptt.pipeline.kit.Utils.withLedger
import munit.FunSuite
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.*
import org.apache.spark.sql.functions.*

import java.sql.Timestamp

class ProcessTestsSuite extends FunSuite:
  private val spark = SparkSession
    .builder()
    .master("local[2]")
    .appName("tester-processBatch")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  private val tinySchema = StructType(
    Seq(
      StructField("passenger_count", IntegerType, nullable = false),
      StructField("tpep_pickup_datetime", TimestampType, nullable = false),
      StructField("trip_distance", DoubleType, nullable = false),
      StructField("filename", StringType, nullable = false),
    ),
  )

  test("empty ledger + new file -> processed"):
    withLedger: db =>
      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
        ),
      )

      val (df, batchResult) = PrimeTimeTravelers.process(spark, inputDf, 1, db)
      assertBatchResult(batchResult, Set("file1"), defaultCountMap.updated("LUNCH", 1L))
      assertEquals(df.filter(col("label") === "LUNCH").select("pct").first().getDouble(0), 100.0)

  test("file already processed -> ledger not updated"):
    withLedger: db =>
      db.conclude(0, Seq("file1"), Map("LUNCH" -> 1L))

      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
        ),
      )

      val (df, batchResult) = PrimeTimeTravelers.process(spark, inputDf, 1, db)
      assertBatchResult(batchResult, Set.empty[String], defaultCountMap.updated("LUNCH", 1L))
      assertEquals(df.filter(col("label") === "LUNCH").select("pct").first().getDouble(0), 100.0)

  test("ledger not empty + new file -> ledger updated"):
    withLedger: db =>
      db.conclude(0, Seq("file1"), Map("LUNCH" -> 1L))

      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file2"),
        ),
      )

      val (df, batchResult) = PrimeTimeTravelers.process(spark, inputDf, 1, db)
      assertBatchResult(batchResult, Set("file2"), defaultCountMap.updated("LUNCH", 2L))
      assertEquals(df.filter(col("label") === "LUNCH").select("pct").first().getDouble(0), 100.0)

  test("ledger not empty + mix of valid and invalid records -> ledger updated"):
    withLedger: db =>
      db.conclude(0, Seq("file1"), Map("LUNCH" -> 1L))

      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file2"),
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file3"),
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file3"),
          Row(2, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file3"),
          Row(3, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file4"),
        ),
      )

      val (df, batchResult) = PrimeTimeTravelers.process(spark, inputDf, 1, db)
      assertBatchResult(batchResult, Set("file2", "file3", "file4"), defaultCountMap.updated("LUNCH", 4L))
      assertEquals(df.filter(col("label") === "LUNCH").select("pct").first().getDouble(0), 100.0)

  test("ledger not empty + invalid records -> buckets not updated, but file registered"):
    withLedger: db =>
      db.conclude(0, Seq("file1"), Map("LUNCH" -> 2L))

      val inputDf = toDf(
        Seq(
          Row(2, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file3"),
          Row(3, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file4"),
        ),
      )

      val (df, batchResult) = PrimeTimeTravelers.process(spark, inputDf, 1, db)
      assertBatchResult(batchResult, Set("file3", "file4"), defaultCountMap.updated("LUNCH", 2L))
      assertEquals(df.filter(col("label") === "LUNCH").select("pct").first().getDouble(0), 100.0)

  test("ledger not empty + new batch with old and new files -> only new files contribute"):
    withLedger: db =>
      db.conclude(0, Seq("file1"), Map("LUNCH" -> 1L))

      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file4"),
        ),
      )

      val (df, batchResult) = PrimeTimeTravelers.process(spark, inputDf, 1, db)
      assertBatchResult(batchResult, Set("file4"), defaultCountMap.updated("LUNCH", 2L))
      assertEquals(df.filter(col("label") === "LUNCH").select("pct").first().getDouble(0), 100.0)

  test("process a file + reprocess it -> no updates"):
    withLedger: db =>
      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
        ),
      )

      val (_, batchResult) = PrimeTimeTravelers.process(spark, inputDf, 0, db)
      assertBatchResult(batchResult, Set("file1"), defaultCountMap.updated("LUNCH", 2L))

      db.conclude(batchResult.batchId, batchResult.processedFiles, batchResult.buckets)

      val (df, batchResult2) = PrimeTimeTravelers.process(spark, inputDf, 1, db)
      assertBatchResult(batchResult2, Set.empty[String], defaultCountMap.updated("LUNCH", 2L))
      assertEquals(df.filter(col("label") === "LUNCH").select("pct").first().getDouble(0), 100.0)

  test("process multiple valid records with varied pick-up hours -> percentages calculated OK"):
    withLedger: db =>
      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
          Row(1, Timestamp.valueOf("1999-01-01 15:11:11"), 1.27, "file1"),
          Row(1, Timestamp.valueOf("1999-01-01 18:11:11"), 1.27, "file1"),
          Row(1, Timestamp.valueOf("1999-01-01 18:11:11"), 1.27, "file1"),
          Row(1, Timestamp.valueOf("1999-01-01 18:11:11"), 1.27, "file1"),
        ),
      )

      val (df, batchResult) = PrimeTimeTravelers.process(spark, inputDf, 0, db)
      assertBatchResult(batchResult, Set("file1"), defaultCountMap ++ Map("LUNCH" ->  2L, "AFTERNOON" -> 1L, "EVENING" -> 3L))
      assertEquals(df.filter(col("label") === "LUNCH").select("pct").first().getDouble(0), 33.33)
      assertEquals(df.filter(col("label") === "AFTERNOON").select("pct").first().getDouble(0), 16.67)
      assertEquals(df.filter(col("label") === "EVENING").select("pct").first().getDouble(0), 50.00)

  private def toDf(rows: Seq[Row]): DataFrame =
    spark.createDataFrame(spark.sparkContext.parallelize(rows), tinySchema)

  override def afterAll(): Unit = spark.stop()

  private def assertBatchResult(
      batchResult: BatchResult,
      expectedFiles: Set[String],
      expectedBuckets: Map[String, Long],
  ): Unit =
    assertEquals(batchResult.processedFiles.toSet, expectedFiles)
    assertEquals(batchResult.buckets, expectedBuckets)
