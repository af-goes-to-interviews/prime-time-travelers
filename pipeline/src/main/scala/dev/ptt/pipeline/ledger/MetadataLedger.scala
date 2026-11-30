package dev.ptt.pipeline.ledger

import java.lang.AutoCloseable
import java.sql.DriverManager
import java.time.Instant
import scala.collection.mutable.ArrayBuffer
import scala.util.Using

class MetadataLedger(dbPath: String) extends AutoCloseable:
  private val connection = DriverManager.getConnection(s"jdbc:sqlite:$dbPath")

  private val CreateTableProcessedFiles: String = """CREATE TABLE IF NOT EXISTS processed_files (
                                                    |file_name TEXT PRIMARY KEY,
                                                    |batch_id INTEGER NOT NULL,
                                                    |processed_at INTEGER NOT NULL
                                                    |)
                                                    |""".stripMargin
  private val CreateTableBuckets = """CREATE TABLE IF NOT EXISTS buckets (
                                     |bucket TEXT PRIMARY KEY,
                                     |count INTEGER NOT NULL
                                     |)""".stripMargin
  private val InsertProcessedFiles = """INSERT INTO processed_files
                                       |(file_name, batch_id, processed_at)
                                       |VALUES (?, ?, ?)
                                       |""".stripMargin

  private val UpsertBuckets = """INSERT INTO buckets (bucket, count)
                                |VALUES (?, ?)
                                |ON CONFLICT (bucket)
                                |DO UPDATE SET count = excluded.count""".stripMargin

  private def init(): Unit =
    Using.resource(connection.createStatement()): stmt =>
      stmt.executeUpdate(CreateTableProcessedFiles)
      stmt.executeUpdate(CreateTableBuckets)

  init()

  def conclude(batchId: Long, fileNames: Seq[String], buckets: Map[String, Long]): Unit =
    connection.setAutoCommit(false)

    try
      add(fileNames, batchId)
      updateBuckets(buckets)
      connection.commit()
    catch
      case e: Exception =>
        try connection.rollback()
        catch case re: Exception => e.addSuppressed(re)
        throw e
    finally connection.setAutoCommit(true)

  private def add(fileNames: Seq[String], batchId: Long): Unit =
    Using.resource(connection.prepareStatement(InsertProcessedFiles)): stmt =>
      val now = Instant.now.getEpochSecond

      for fn <- fileNames do
        stmt.setString(1, fn)
        stmt.setLong(2, batchId)
        stmt.setLong(3, now)
        stmt.addBatch()

      stmt.executeBatch()

  private def updateBuckets(buckets: Map[String, Long]): Unit =
    Using.resource(connection.prepareStatement(UpsertBuckets)): stmt =>
      for (bucket, count) <- buckets do
        stmt.setString(1, bucket)
        stmt.setLong(2, count)
        stmt.addBatch()

      stmt.executeBatch()

  def listAll(): Seq[String] =
    Using.resource(connection.createStatement()): stmt =>
      Using.resource(stmt.executeQuery("SELECT file_name FROM processed_files")): rs =>
        val files = ArrayBuffer.empty[String]

        while rs.next() do files += rs.getString("file_name")

        files.toSeq

  def currentBuckets(): Map[String, Long] =
    Using.resource(connection.createStatement()): stmt =>
      Using.resource(stmt.executeQuery("SELECT bucket, count FROM buckets")): rs =>
        val buckets = scala.collection.mutable.Map.empty[String, Long]

        while rs.next() do buckets += rs.getString(1) -> rs.getLong(2)

        buckets.toMap

  override def close(): Unit = connection.close()
