package dev.ptt.pipeline.kit

import dev.ptt.pipeline.ledger.MetadataLedger

import java.nio.file.Files
import java.nio.file.Path
import scala.util.Using

object Utils:

  import scala.jdk.CollectionConverters.*

  def deleteContents(dir: Path): Unit =
    Using.resource(Files.walk(dir)): it =>
      it.iterator().asScala.filter(_ != dir).toSeq.reverse.foreach(Files.delete)

  def withLedger(testBlock: MetadataLedger => Unit): Unit =
    val dir = Files.createTempDirectory("ptt-tests")
    val dbPath = dir.resolve("metadata.db")

    try
      Using.resource(MetadataLedger(dbPath.toString)): db =>
        testBlock(db)
    finally
      Files.deleteIfExists(dbPath)
      deleteContents(dir)
      Files.deleteIfExists(dir)
