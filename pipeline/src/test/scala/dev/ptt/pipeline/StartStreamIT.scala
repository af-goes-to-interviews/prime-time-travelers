package dev.ptt.pipeline

import dev.ptt.pipeline.domain.Label.*
import dev.ptt.pipeline.kit.Utils.deleteContents
import dev.ptt.pipeline.kit.Utils.withLedger
import dev.ptt.pipeline.ledger.MetadataLedger
import munit.FunSuite
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import scala.util.Using

class StartStreamIT extends FunSuite:
  private val spark = SparkSession
    .builder()
    .master("local[2]")
    .appName("tester-startStream")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  test("empty ledger + no input files -> nothing persisted"):
    withLedger: db =>
      val query = PrimeTimeTravelers.startStream(spark, "/tmp/in", "/tmp/checkpoints", db, publishToNothing)
      try query.processAllAvailable()
      finally query.stop()

      assert(db.currentBuckets().isEmpty)
      assert(db.listAll().isEmpty)

  test("empty ledger + 3 input files -> ledger updated"):
    val inputFiles = Seq("valid_1.csv", "invalid_1.csv", "valid_2.csv")
    addInput(inputFiles)

    withLedger: db =>
      val query = PrimeTimeTravelers.startStream(spark, "/tmp/in", "/tmp/checkpoints", db, publishToNothing)
      try query.processAllAvailable()
      finally query.stop()

      assertEquals(
        db.currentBuckets(),
        defaultCountMap ++ Map(Evening.desc -> 1L, Night.desc -> 1L),
      )
      assertProcessedFilesMatch(db, inputFiles)

  test("empty ledger + 3 input files + publish throws exception -> ledger not updated"):
    val inputFiles = Seq("valid_1.csv", "invalid_1.csv", "valid_2.csv")
    addInput(inputFiles)

    withLedger: db =>
      var publishCalled = false
      val query =
        PrimeTimeTravelers.startStream(
          spark,
          "/tmp/in",
          "/tmp/checkpoints",
          db,
          df =>
            publishCalled = true
            throw Exception("potato"),
        )
      val ex = intercept[Throwable] {
        try query.processAllAvailable()
        finally query.stop()
      }

      assert(publishCalled)
      assert(!ex.getMessage.isBlank)
      assert(db.currentBuckets().isEmpty)
      assert(db.listAll().isEmpty)

  test(
    "empty ledger + 3 input files + publish throws exception + restart query -> ledger not updated first time, OK the second time",
  ):
    val inputFiles = Seq("valid_1.csv", "invalid_1.csv", "valid_2.csv")
    addInput(inputFiles)

    withLedger: db =>
      var publishCalled = false
      try
        val query =
          PrimeTimeTravelers.startStream(
            spark,
            "/tmp/in",
            "/tmp/checkpoints",
            db,
            df =>
              publishCalled = true
              throw Exception("potato"),
          )
        try query.processAllAvailable()
        finally query.stop()
      catch case t: Throwable => ()
      finally
        assert(publishCalled)
        assert(db.currentBuckets().isEmpty)
        assert(db.listAll().isEmpty)

      val query = PrimeTimeTravelers.startStream(spark, "/tmp/in", "/tmp/checkpoints", db, publishToNothing)
      try query.processAllAvailable()
      finally query.stop()

      assertEquals(db.currentBuckets(), defaultCountMap ++ Map(Evening.desc -> 1L, Night.desc -> 1L))
      assertProcessedFilesMatch(db, inputFiles)

  test("empty ledger + 3 input files + restart query with existing checkpoints -> ledger updated only the first time"):
    val inputFiles = Seq("valid_1.csv", "invalid_1.csv", "valid_2.csv")
    addInput(inputFiles)

    withLedger: db =>
      val query = PrimeTimeTravelers.startStream(spark, "/tmp/in", "/tmp/checkpoints", db, publishToNothing)
      try query.processAllAvailable()
      finally query.stop()

      val expectedBuckets = defaultCountMap ++ Map(Evening.desc -> 1L, Night.desc -> 1L)
      assertEquals(db.currentBuckets(), expectedBuckets)

      val query2 = PrimeTimeTravelers.startStream(spark, "/tmp/in", "/tmp/checkpoints", db, publishToNothing)
      try query2.processAllAvailable()
      finally query2.stop()

      assertEquals(db.currentBuckets(), expectedBuckets)
      assertProcessedFilesMatch(db, inputFiles)

  test("empty ledger + 3 input files + restart query with deleted checkpoints -> ledger updated only the first time"):
    val inputFiles = Seq("valid_1.csv", "invalid_1.csv", "valid_2.csv")
    addInput(inputFiles)

    withLedger: db =>
      val query = PrimeTimeTravelers.startStream(spark, "/tmp/in", "/tmp/checkpoints", db, publishToNothing)
      try query.processAllAvailable()
      finally query.stop()

      deleteContents(CheckpointsDir)

      val query2 = PrimeTimeTravelers.startStream(spark, "/tmp/in", "/tmp/checkpoints", db, publishToNothing)
      try query2.processAllAvailable()
      finally query2.stop()

      assertEquals(db.currentBuckets(), defaultCountMap ++ Map(Evening.desc -> 1L, Night.desc -> 1L))
      assertProcessedFilesMatch(db, inputFiles)

  test(
    "1 file already processed + 3 input files (old one still there) -> file already processed is not processed again",
  ):
    val inputFiles = Seq("valid_1.csv", "invalid_1.csv", "valid_2.csv")
    addInput(inputFiles)

    withLedger: db =>
      db.conclude(123, Seq(s"file://${InputDir.resolve("valid_1.csv").toString}"), Map("EVENING" -> 1L))

      val query = PrimeTimeTravelers.startStream(spark, "/tmp/in", "/tmp/checkpoints", db, publishToNothing)
      try query.processAllAvailable()
      finally query.stop()

      assertEquals(db.currentBuckets(), defaultCountMap ++ Map(Evening.desc -> 1L, Night.desc -> 1L))
      assertProcessedFilesMatch(db, inputFiles)

  private val InputDir: Path = Path.of("/tmp/in")
  private val CheckpointsDir = Path.of("/tmp/checkpoints")

  override def beforeAll(): Unit =
    Files.createDirectory(InputDir)
    Files.createDirectory(CheckpointsDir)

  override def afterAll(): Unit =
    Files.deleteIfExists(InputDir)
    Files.deleteIfExists(CheckpointsDir)
    spark.stop()

  override def afterEach(context: AfterEach): Unit =
    deleteContents(InputDir)
    deleteContents(CheckpointsDir)

  private def assertProcessedFilesMatch(db: MetadataLedger, files: Seq[String]): Unit =
    assertEquals(db.listAll().toSet, files.map(f => s"file://${InputDir.resolve(f).toString}").toSet)

  private def copyResource(name: String): Unit =
    val stream = Option(getClass.getClassLoader.getResourceAsStream(name))
      .getOrElse(throw new IllegalArgumentException(s"Missing test resource: $name"))

    Using.resource(stream): contents =>
      Files.copy(contents, InputDir.resolve(name), StandardCopyOption.REPLACE_EXISTING)

  private def addInput(files: Seq[String]): Unit =
    files.foreach: fn =>
      copyResource(fn)

  private def publishToNothing(df: DataFrame): Unit = ()
