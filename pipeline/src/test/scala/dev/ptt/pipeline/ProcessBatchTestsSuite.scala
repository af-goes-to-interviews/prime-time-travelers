package dev.ptt.pipeline

import dev.ptt.pipeline.ledger.MetadataLedger
import munit.FunSuite
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.*

import java.nio.file.Files
import java.sql.Timestamp
import scala.util.Using

class ProcessBatchTestsSuite extends FunSuite:
  private val spark = SparkSession
    .builder()
    .master("local[2]")
    .appName("tester")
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

      PrimeTimeTravelers.processBatch(inputDf, 1, db)

      val processedFiles = db.listAll()
      val buckets = db.currentBuckets()

      assertEquals(processedFiles.toSet, Set("file1"))
      assertEquals(buckets, Map("LUNCH" -> 1L))

  test("file already processed -> ledger not updated"):
    withLedger: db =>
      db.conclude(0, Seq("file1"), Map("LUNCH" -> 1L))

      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
        ),
      )

      PrimeTimeTravelers.processBatch(inputDf, 1, db)

      val processedFiles = db.listAll()
      val buckets = db.currentBuckets()

      assertEquals(processedFiles.toSet, Set("file1"))
      assertEquals(buckets, Map("LUNCH" -> 1L))

  test("ledger not empty + new file -> ledger updated"):
    withLedger: db =>
      db.conclude(0, Seq("file1"), Map("LUNCH" -> 1L))

      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file2"),
        ),
      )

      PrimeTimeTravelers.processBatch(inputDf, 1, db)

      val processedFiles = db.listAll()
      val buckets = db.currentBuckets()

      assertEquals(processedFiles.toSet, Set("file1", "file2"))
      assertEquals(buckets, Map("LUNCH" -> 2L))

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

      PrimeTimeTravelers.processBatch(inputDf, 1, db)

      val processedFiles = db.listAll()
      val buckets = db.currentBuckets()

      assertEquals(processedFiles.toSet, Set("file1", "file2", "file3", "file4"))
      assertEquals(buckets, Map("LUNCH" -> 4L))

  test("ledger not empty + invalid records -> buckets not updated, but file registered"):
    withLedger: db =>
      db.conclude(0, Seq("file1"), Map("LUNCH" -> 1L))

      val inputDf = toDf(
        Seq(
          Row(2, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file3"),
          Row(3, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file4"),
        ),
      )

      PrimeTimeTravelers.processBatch(inputDf, 1, db)

      val processedFiles = db.listAll()
      val buckets = db.currentBuckets()

      assertEquals(processedFiles.toSet, Set("file1", "file3", "file4"))
      assertEquals(buckets, Map("LUNCH" -> 1L))

  test("ledger not empty + new batch with old and new files -> only new files contribute"):
    withLedger: db =>
      db.conclude(0, Seq("file1"), Map("LUNCH" -> 1L))

      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file4"),
        ),
      )

      PrimeTimeTravelers.processBatch(inputDf, 1, db)

      val processedFiles = db.listAll()
      val buckets = db.currentBuckets()

      assertEquals(processedFiles.toSet, Set("file1", "file4"))
      assertEquals(buckets, Map("LUNCH" -> 2L))

  test("process a file + reprocess it -> no updates"):
    withLedger: db =>
      val inputDf = toDf(
        Seq(
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
          Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27, "file1"),
        ),
      )

      PrimeTimeTravelers.processBatch(inputDf, 0, db)

      val processedFiles = db.listAll()
      val buckets = db.currentBuckets()

      assertEquals(processedFiles.toSet, Set("file1"))
      assertEquals(buckets, Map("LUNCH" -> 2L))

      PrimeTimeTravelers.processBatch(inputDf, 1, db)

      val processedFiles2 = db.listAll()
      val buckets2 = db.currentBuckets()

      assertEquals(processedFiles2.toSet, Set("file1"))
      assertEquals(buckets2, Map("LUNCH" -> 2L))

  private def withLedger(testBlock: MetadataLedger => Unit): Unit =
    val dir = Files.createTempDirectory("ptt-tests")
    val dbPath = dir.resolve("metadata.db")

    try
      Using.resource(MetadataLedger(dbPath.toString)): db =>
        testBlock
    finally
      Files.deleteIfExists(dbPath)
      Files.deleteIfExists(dir)

  private def toDf(rows: Seq[Row]): DataFrame =
    spark.createDataFrame(spark.sparkContext.parallelize(rows), tinySchema)
