/*
 * Copyright (2026) The Delta Lake Project Authors.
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

package io.delta.workload.tables

import java.nio.file.Path

import io.delta.workload.deltaharness.DeltaHarness
import io.delta.workload.log.DeletionVector

/** Reads the exact serialized bitmap of an inline or UUID-relative deletion vector. */
object DeletionVectorPayloads {
  def sidecar(table: Path, dv: DeletionVector): Path =
    DeltaHarness.get.deletionVectorPath(table, dv)

  def payload(table: Path, dv: DeletionVector): Array[Byte] =
    DeltaHarness.get.deletionVectorBytes(table, dv)
}
