package dev.ptt.pipeline.domain

import org.apache.spark.sql.types.DoubleType
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.types.TimestampType

object Schemas:
  val csvSchema = StructType(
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

  val bucketsSchema = StructType(
    Seq(
      StructField("label", StringType, nullable = false),
      StructField("count", LongType, nullable = false),
    ),
  )
