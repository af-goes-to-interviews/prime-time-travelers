package dev.ptt.pipeline.ledger

import munit.FunSuite

import java.nio.file.Files
import java.nio.file.Path

class MetadataLedgerTestsSuite extends FunSuite:

  test("conclude"):
    val db = MetadataLedger("/tmp/metadata_ledger_tests")

    db.conclude(1L, Seq("potato"), Map("abc" -> 1L, "def" -> 2L, "ghi" -> 3L))

    assertEquals(db.listAll(), Seq("potato"))
    assertEquals(db.currentBuckets(), Map("abc" -> 1L, "def" -> 2L, "ghi" -> 3L))

    Files.deleteIfExists(Path.of("/tmp/metadata_ledger_tests"))
