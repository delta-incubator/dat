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

package io.delta.workload.deltaharness

import java.io.DataInputStream
import java.nio.file.{Files, Path, Paths}

import scala.collection.JavaConverters._
import scala.collection.mutable

import org.apache.hadoop.fs.{Path => HadoopPath}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, Snapshot => DeltaSnapshot}
import org.apache.spark.sql.delta.actions.{Action, AddFile, DeletionVectorDescriptor, DomainMetadata, FileAction, SetTransaction}
// Hide Spark's types.Metadata so the unqualified `Metadata` is this package's typed case class.
import org.apache.spark.sql.types.{Metadata => _, _}

import org.apache.spark.sql.delta.deletionvectors.RoaringBitmapArray
import org.apache.spark.sql.delta.storage.dv.DeletionVectorStore
import org.apache.spark.sql.delta.util.FileNames
import io.delta.workload.log.DeletionVector
import io.delta.workload.model.{AddDomainMetadata, AppTxn}

class DeltaSparkHarness extends SparkRowMaterializer {
  override def openLog(spark: SparkSession, tablePath: String): LogView = {
    DeltaLog.clearCache()
    new DeltaSparkLogView(DeltaLog.forTable(spark, tablePath))
  }

  override def commit(spark: SparkSession, tablePath: String, req: CommitRequest): Seq[String] = {
    DeltaLog.clearCache()
    val deltaLog = DeltaLog.forTable(spark, tablePath)
    val txn = deltaLog.startTransaction()
    val now = System.currentTimeMillis()

    // Metadata (schema/properties) is updated first so writeFiles writes against the new schema.
    if (req.schemaJson.isDefined || req.properties.isDefined) {
      val current = txn.metadata
      txn.updateMetadata(current.copy(
        schemaString = req.schemaJson.getOrElse(current.schemaString),
        configuration = req.properties.map(current.configuration ++ _).getOrElse(current.configuration)))
    }

    // Engine-written data files: column mapping / partitioning / stats all handled by writeFiles.
    // Commit ALL file actions it returns (AddFile + AddCDCFile when change data feed is enabled);
    // only the AddFile paths are returned (for ordinal-based remove resolution).
    val fileActions: Seq[FileAction] = req.addDataParquet.flatMap { p =>
      txn.writeFiles(spark.read.parquet(p))
    }

    val manual = mutable.ArrayBuffer[Action]()
    req.setTransaction.foreach { t => manual += SetTransaction(t.appId, t.version, Some(now)) }

    if (req.removeFiles.nonEmpty) {
      // Tombstone the matching ACTIVE file so the RemoveFile inherits its partitionValues/size/
      // stats (extendedFileMetadata) — column-mapping- and partition-correct, derived not guessed.
      val active = txn.snapshot.allFiles.collect().map(a => a.path -> a).toMap
      req.removeFiles.foreach { rf =>
        val add = active.getOrElse(rf.path, throw new IllegalStateException(
          s"removeFiles references a path not active in the table: ${rf.path}"))
        manual += add.removeWithTimestamp(now, rf.dataChange)
      }
    }

    req.addDomainMetadata.foreach { dm => manual += DomainMetadata(dm.domain, dm.configuration, removed = false) }
    req.removeDomainMetadata.foreach { domain => manual += DomainMetadata(domain, "", removed = true) }

    txn.commit(fileActions ++ manual.toSeq, DeltaOperations.ManualUpdate)
    DeltaLog.clearCache()
    fileActions.collect { case a: AddFile => a.path }
  }

  private def descriptor(dv: DeletionVector): DeletionVectorDescriptor = {
    val offset = dv.offset.asInstanceOf[Option[Number]].map(n => Math.toIntExact(n.longValue()))
    DeletionVectorDescriptor(dv.storageType, dv.pathOrInlineDv, offset,
      dv.sizeInBytes, dv.cardinality)
  }

  override def deletionVectorPath(table: Path, dv: DeletionVector): Path =
    Paths.get(descriptor(dv).absolutePath(new HadoopPath(table.toUri)).toUri.getPath)

  override def deletionVectorBytes(table: Path, dv: DeletionVector): Array[Byte] = {
    if (dv.storageType == "i") descriptor(dv).inlineData
    else {
      require(dv.storageType == "u")
      val file = deletionVectorPath(table, dv)
      require(file.normalize().startsWith(table.normalize()))
      val offset = descriptor(dv).offset.get
      require(offset > 0)
      require(Files.size(file) >= offset.toLong + 4L + dv.sizeInBytes + 4L)
      val input = new DataInputStream(Files.newInputStream(file))
      try {
        require(input.readByte() == DeletionVectorStore.DV_FILE_FORMAT_VERSION_ID_V1)
        input.skipNBytes(offset.toLong - 1L)
        DeletionVectorStore.readRangeFromStream(input, dv.sizeInBytes)
      } finally input.close()
    }
  }

  override def inlineDeletionVector(bytes: Array[Byte], cardinality: Long): DeletionVector = {
    val dv = DeletionVectorDescriptor.inlineInLog(bytes, cardinality)
    DeletionVector(dv.storageType, dv.pathOrInlineDv, dv.offset, dv.sizeInBytes, dv.cardinality)
  }

  override def deletionVectorRows(bytes: Array[Byte]): Seq[Long] =
    RoaringBitmapArray.readFrom(bytes).toArray.toSeq

  override def compactLog(spark: SparkSession, table: Path, start: Long, end: Long): String = {
    val log = DeltaLog.forTable(spark, table.toString)
    val replay = new RetainedLogReplay
    (start to end).foreach { version =>
      val lines = Files.readAllLines(table.resolve(f"_delta_log/$version%020d.json"))
      replay.append(version, lines.asScala.iterator.map(Action.fromJson))
    }
    val path = FileNames.compactedDeltaFile(log.logPath, start, end)
    log.store.write(path, replay.checkpoint.map(_.json),
      overwrite = false, log.newDeltaHadoopConf())
    path.getName
  }

  override def schemaAt(
      spark: SparkSession, tablePath: String, version: Option[Long]): StructType = {
    val log = openLog(spark, tablePath)
    val snapshot = version.map(log.getSnapshotAt).getOrElse(log.update())
    snapshot.snapshot.metadata.schema
  }
}

private class DeltaSparkLogView(inner: DeltaLog) extends LogView {
  override def update(): ResolvedSnapshot = new DeltaSparkResolvedSnapshot(inner.update())
  override def getSnapshotAt(version: Long): ResolvedSnapshot =
    new DeltaSparkResolvedSnapshot(inner.getSnapshotAt(version))
  override def checkpoint(): Unit = inner.checkpoint()
  override def checkpoint(version: Long): Unit = inner.checkpoint(inner.getSnapshotAt(version))
}

private class DeltaSparkResolvedSnapshot(inner: DeltaSnapshot) extends ResolvedSnapshot {
  override def version: Long = inner.version
  override def checkpointVersion: Long = inner.logSegment.checkpointProvider.version
  override def deltaFileNames: Seq[String] = inner.logSegment.deltas.map(_.getPath.getName).toSeq

  override def snapshot: Snapshot = {
    val p = inner.protocol
    val m = inner.metadata
    Snapshot(
      version = inner.version,
      protocol = Protocol(
        minReaderVersion = p.minReaderVersion,
        minWriterVersion = p.minWriterVersion,
        readerFeatures = p.readerFeatures.map(_.toSeq.sorted),
        writerFeatures = p.writerFeatures.map(_.toSeq.sorted)),
      metadata = Metadata(
        id = m.id,
        name = Option(m.name),
        description = Option(m.description),
        format = Format(m.format.provider, m.format.options),
        schema = m.schema,
        partitionColumns = m.partitionColumns,
        createdTime = m.createdTime,
        configuration = m.configuration))
  }

  override def allFiles: DataFrame = {
    val ds = inner.allFiles
    val spark = ds.sparkSession
    import spark.implicits._
    ds.map(f => (f.path, f.size, f.partitionValues, f.json))
      .toDF("path", "size", "partitionValues", "json")
  }

  override def domainMetadata: Seq[AddDomainMetadata] =
    inner.domainMetadata.toSeq.map(dm => AddDomainMetadata(dm.domain, dm.configuration))

  override def setTransactions: Seq[AppTxn] =
    inner.setTransactions.toSeq.map(t => AppTxn(t.appId, t.version))
}
