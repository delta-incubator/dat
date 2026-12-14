/*
 * Copyright (2025) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.delta.workload

import java.nio.file.{Files, Path}

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.commons.io.FileUtils
import org.apache.spark.sql.SparkSession

import io.delta.workload.capture.{CdfCapture, CheckpointCapture, CrcCapture, ReadCapture, SnapshotCapture, TableInfoCapture}
import io.delta.workload.deltaharness.DeltaHarness
import io.delta.workload.engine.SpecOutcome
import io.delta.workload.json.JsonUtil
import io.delta.workload.model._
import io.delta.workload.validate.WorkloadValidator

/**
 * Internal workload generation engine. Use [[WorkloadTestSuite]] as the public API:
 *
 * {{{
 * class DeletionVectorsSuite extends WorkloadTestSuite("deletion_vectors") {
 *   test("dv_delete_basic") {
 *     sql("CREATE TABLE tbl (id INT, name STRING) USING delta " +
 *       "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
 *     sql("INSERT INTO tbl VALUES (1,'a'),(2,'b'),(3,'c')")
 *     sql("DELETE FROM tbl WHERE id = 2")
 *     val t = registerTable("tbl")
 *     readSpec(t)
 *     readSpec(t, version = 0)
 *     readSpec(t, predicate = "id > 1")
 *     snapshotSpec(t)
 *   }
 * }
 * }}}
 */
object WorkloadGenerator {

  private def checkAssertion(config: HasAssertion[_], specPath: Path): Unit = {
    config.assertion.foreach { check =>
      val node = JsonUtil.mapper.readTree(Files.readAllBytes(specPath))
      check(node)
    }
  }

  private[workload] def generateTable(
      spark: SparkSession,
      ts: TableDecl,
      outputBase: Path): String = {
    val dirName = ts.outputName
    val testOutputDir = outputBase.resolve(dirName)

    println(s"--- $dirName ---")

    if (Files.exists(testOutputDir)) FileUtils.deleteDirectory(testOutputDir.toFile)
    Files.createDirectories(testOutputDir)
    val specsDir = testOutputDir.resolve("specs")
    Files.createDirectories(specsDir)
    Files.createDirectories(testOutputDir.resolve("expected"))
    DeltaHarness.get.captureSessionSettings(spark, testOutputDir)

    // Copy the Delta table, skipping two kinds of file:
    //  - transient `.crc.<uuid>.tmp` files some engines write and delete shortly after, which can
    //    disappear between listing and copying.
    //  - Hadoop CRC sidecars (dot-prefixed `.NAME.crc`), which go stale on any `mutateTable` /
    //    `modifyCommitActions` and make `ChecksumFileSystem` reject the corrupted file; workloads
    //    read via `RawLocalFileSystem`, so the sidecars carry nothing for consumers.
    // Delta version-checksums (`_delta_log/NNN.crc`, no dot prefix) are kept: those are
    // protocol-level artifacts.
    val destTablePath = testOutputDir.resolve("delta")
    val copyFilter: java.io.FileFilter = (f: java.io.File) => {
      val n = f.getName
      val isTransientTmp = n.startsWith(".") && (n.contains(".tmp") || n.endsWith(".tmp"))
      val isHadoopCrc = n.startsWith(".") && n.endsWith(".crc")
      !(isTransientTmp || isHadoopCrc)
    }
    FileUtils.copyDirectory(ts.sourcePath.toFile, destTablePath.toFile, copyFilter)

    ts.mutations.foreach { mutate =>
      mutate(destTablePath)
    }

    val snapshotNames = mutable.ArrayBuffer[String]()
    val explicits = if (ts.snapshotSpecs.isEmpty) {
      Seq(SnapshotSpecConfig(SnapshotQuery()))
    } else ts.snapshotSpecs
    for (ss <- explicits) {
      val specPath = SnapshotCapture.capture(spark, dirName, destTablePath, specsDir,
        query = ss.query, expectError = ss.expectError)
      val specName = specPath.getFileName.toString.stripSuffix(".json")
      if (!snapshotNames.contains(specName)) snapshotNames += specName
      checkAssertion(ss, specPath)
    }

    val readNames = mutable.ArrayBuffer[String]()
    for (rs <- ts.readSpecs) {
      ReadCapture.capture(spark, dirName, destTablePath, testOutputDir, specsDir,
        name = rs.name, query = rs.query, expectError = rs.expectError,
        countOnly = rs.countOnly)
      val specName = s"${dirName}_${rs.name}"
      readNames += specName
      checkAssertion(rs, specsDir.resolve(s"$specName.json"))
    }

    // For a write workload, emit a baseline unfiltered read of the final table. Its expected_data
    // is the final-state row ground truth, validated against the replay, so the write spec's data
    // is carried by an ordinary read spec.
    if (ts.writeBuilder.isDefined && !readNames.contains(s"${dirName}_latest")) {
      ReadCapture.capture(spark, dirName, destTablePath, testOutputDir, specsDir, name = "latest")
      readNames += s"${dirName}_latest"
    }

    // Write spec: serialize the recorded commit history into specs/ + expected/<name>_write/.
    ts.writeBuilder.foreach { builder =>
      builder.buildSpec(spark, destTablePath, testOutputDir)
    }

    // Running count of all specs generated for this case.
    var totalSpecCount = 0

    for (cs <- ts.cdfSpecs) {
      val specPath = CdfCapture.capture(spark, dirName, destTablePath, testOutputDir, specsDir,
        name = cs.name, startVersion = cs.startVersion, endVersion = cs.endVersion,
        startTimestamp = cs.startTimestamp, endTimestamp = cs.endTimestamp,
        predicate = cs.predicate, columns = cs.columns, expectError = cs.expectError)
      totalSpecCount += 1
      checkAssertion(cs, specPath)
    }

    for (cp <- ts.checkpointSpecs) {
      val specPath = CheckpointCapture.capture(spark, dirName, destTablePath, specsDir,
        version = cp.version, name = cp.name)
      totalSpecCount += 1
      checkAssertion(cp, specPath)
    }

    for (crc <- ts.crcSpecs) {
      CrcCapture.capture(spark, dirName, destTablePath, specsDir,
        version = crc.version, name = crc.name).foreach { p =>
        totalSpecCount += 1
        checkAssertion(crc, p)
      }
    }

    // table_info.json. An intentionally-mutated table (corruption / deleted-log tests) may be
    // unreadable and so can't produce it; an unmutated table that fails here is a real bug, so
    // only a mutated table tolerates the failure.
    try {
      TableInfoCapture.write(spark, destTablePath, testOutputDir,
        name = dirName, description = ts.description, tags = ts.tags)
    } catch {
      case NonFatal(e) if ts.mutations.nonEmpty =>
        SpecOutcome.rethrowFatal(e)
        System.err.println(s"WARN: skipping table_info.json for mutated table $dirName: ${e.getMessage}")
    }

    // Self-validate the write workload: the single WorkloadValidator replays the write spec into
    // a fresh table and re-checks the write-derived read/snapshot specs against it.
    ts.writeBuilder.foreach { _ =>
      val result = WorkloadValidator.validateTestDir(spark, testOutputDir)
      require(result.success,
        s"Write spec validation FAILED for $dirName:\n  ${result.errors.mkString("\n  ")}")
    }

    // Repro placeholder
    val reproDir = testOutputDir.resolve("repro")
    Files.createDirectories(reproDir)
    Files.write(reproDir.resolve("generate.scala"),
      s"// Generated by ${ts.outputName} test\n".getBytes("UTF-8"))

    totalSpecCount += snapshotNames.size + readNames.size
    println(s"  $dirName: $totalSpecCount specs")

    dirName
  }

}
