package dev.ptt.pipeline

import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.types.StructType

object BigQuerySmokeTest:

  private val tinySchema = StructType(
    Seq(
      StructField("label", StringType, nullable = false),
      StructField("count", LongType, nullable = false),
    ),
  )

  def main(args: Array[String]): Unit =
    val spark = SparkSession
      .builder()
      .appName("ptt-bigquery-smoke-test")
      .getOrCreate()

    try

      val x = spark.createDataFrame(spark.sparkContext.parallelize(Seq(Row("connector-smoke-test", 1L))), tinySchema)

      x.write
        .format("bigquery")
        .option("project", "prime-time-travelers")
        .option("parentProject", "prime-time-travelers")
        .option("writeMethod", "direct")
        .mode("append")
        .save("prime-time-travelers:prime_time_travelers.connector_smoke_test")
    finally spark.stop()
