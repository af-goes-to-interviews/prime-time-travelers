package dev.ptt.replayer

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import scala.io.Source
import scala.jdk.CollectionConverters.*
import scala.util.Using

object Replayer:
  private val inputDir: Path = dirFromSysProps("replayer.inputDir")
  private val outputDir: Path = dirFromSysProps("replayer.outputDir")

  private def dirFromSysProps(property: String): Path =
    sys.props.get(property) match
      case Some(p) =>
        val path = Path.of(p)
        if Files.isDirectory(path) then path
        else sys.error(s"Property $property does not point to a directory.")
      case None => sys.error(s"Mandatory property $property is missing.")

  @main def main(): Unit =
    var fileCounter = 1

    Using.resource(Files.list(inputDir)): dirIt =>
      dirIt
        .iterator()
        .asScala
        .filter(p => Files.isRegularFile(p) && p.getFileName.toString.endsWith(".csv"))
        .toList
        .sortBy(_.getFileName.toString)
        .foreach: path =>
          println(s"Processing input file $path")

          Using.resource(Source.fromFile(path.toAbsolutePath.toString)): src =>
            val linesIt = src.getLines()

            if linesIt.hasNext then
              val header = linesIt.next()

              linesIt
                .grouped(100)
                .foreach: batch =>
                  val fn = s"data_$fileCounter.csv"
                  Files.write(outputDir.resolve(fn), (header :: batch.toList).asJava, StandardCharsets.UTF_8)
                  println(s"Published file $fn to $outputDir")
                  fileCounter += 1

                  Thread.sleep(5_000)
