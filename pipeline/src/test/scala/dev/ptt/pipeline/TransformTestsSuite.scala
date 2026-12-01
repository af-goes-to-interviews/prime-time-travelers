package dev.ptt.pipeline

import munit.FunSuite
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.*

import java.sql.Timestamp

class TransformTestsSuite extends FunSuite:
  private val spark = SparkSession
    .builder()
    .master("local[2]")
    .appName("tester-transform")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  private val tinySchema = StructType(
    Seq(
      StructField("passenger_count", IntegerType, nullable = false),
      StructField("tpep_pickup_datetime", TimestampType, nullable = false),
      StructField("trip_distance", DoubleType, nullable = false),
    ),
  )

  test("empty DF -> no buckets"):
    val inputDf = toDf(Seq.empty[Row])

    assert(PrimeTimeTravelers.transform(inputDf).isEmpty)

  test("no suitable passenger_count -> no buckets"):
    val inputDf = toDf(
      Seq(
        Row(3, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27),
      ),
    )

    assert(PrimeTimeTravelers.transform(inputDf).isEmpty)

  test("3 records for LUNCH -> result with one bucket"):
    val inputDf = toDf(
      Seq(
        Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 12:11:11"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 13:11:11"), 1.27),
      ),
    )
    val result = PrimeTimeTravelers.transform(inputDf)

    assertEquals(result.count(), 1L)
    assertEquals(
      expected(result),
      Map("LUNCH" -> 3L),
    )

  test("3 records for LUNCH, with 4.44 miles each -> no buckets"):
    val inputDf = toDf(
      Seq(
        Row(1, Timestamp.valueOf("1999-01-01 11:11:11"), 4.44),
        Row(1, Timestamp.valueOf("1999-01-01 12:11:11"), 4.44),
        Row(1, Timestamp.valueOf("1999-01-01 13:11:11"), 4.44),
      ),
    )

    assert(PrimeTimeTravelers.transform(inputDf).isEmpty)

  test("1 record for each bucket, mixed with invalid records -> result with 5 buckets"):
    val inputDf = toDf(
      Seq(
        Row(1, Timestamp.valueOf("1999-01-01 10:11:11"), 1.27),
        Row(3, Timestamp.valueOf("1999-01-01 10:11:11"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 12:11:11"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 15:11:11"), 1.27),
        Row(0, Timestamp.valueOf("1999-01-01 15:11:11"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 19:11:11"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 02:11:11"), 1.27),
        Row(10, Timestamp.valueOf("1999-01-01 02:11:11"), 1.27),
      ),
    )
    val result = PrimeTimeTravelers.transform(inputDf)

    assertEquals(result.count(), 5L)
    assertEquals(
      expected(result),
      Map("MORNING" -> 1L, "LUNCH" -> 1L, "AFTERNOON" -> 1L, "EVENING" -> 1L, "NIGHT" -> 1L),
    )

  test("1 record for each bucket, close to boundaries -> result with 5 buckets"):
    val inputDf = toDf(
      Seq(
        Row(1, Timestamp.valueOf("1999-01-01 04:00:00"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 10:59:59"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 11:00:00"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 13:59:59"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 14:00:00"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 17:59:59"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 18:00:00"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 22:59:59"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 23:00:00"), 1.27),
        Row(1, Timestamp.valueOf("1999-01-01 03:59:59"), 1.27),
      ),
    )
    val result = PrimeTimeTravelers.transform(inputDf)

    assertEquals(result.count(), 5L)
    assertEquals(
      expected(result),
      Map("MORNING" -> 2L, "LUNCH" -> 2L, "AFTERNOON" -> 2L, "EVENING" -> 2L, "NIGHT" -> 2L),
    )

  override def afterAll(): Unit = spark.stop()

  private def toDf(rows: Seq[Row]): DataFrame =
    spark.createDataFrame(spark.sparkContext.parallelize(rows), tinySchema)

  private def expected(result: DataFrame): Map[String, Long] =
    result.collect().map(row => row.getAs[String]("label") -> row.getAs[Long]("count")).toMap
