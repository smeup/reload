/*
 * Copyright 2020 The Reload project Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package com.smeup.dbnative.model

/**
 * @property fileKeys the key fields, in key order (names only).
 * @property descendingKeys the key fields of [fileKeys] declared `DESCEND` in the DDS: their values run from the highest
 * to the lowest in key order. ORDER BY and the positioning operations (SETLL, SETGT, READ, READP...) follow the
 * direction of each key, as on IBM i. Empty: every key is ascending.
 * @property implicitWhere the select/omit rules of a logical file (DDS `S`/`O`), as an SQL condition on the columns of
 * [tableName] (e.g. `"F§D04B" IN ('A', 'Z')`): the file reads only the records that meet it, as on IBM i. Written as it
 * is into the SQL (the metadata is a trusted source). Empty: no select/omit.
 * @property joinType the kind of join of a join logical file (DDS `JFILE`/`JOIN`/`JFLD`): `INNER`, or `LEFT` for a file
 * with `JDFTVAL` (the records of the primary file without a match are read, the fields of the other files with their
 * default value: 0, blanks). Empty: not a join logical file.
 * @property joins the joins of a join logical file, in the order of the DDS; [tableName] is its primary file, the one
 * that gives the key, the RRN and the order of the records (see [JoinMetadata]). Empty: not a join logical file.
 */
data class FileMetadata @JvmOverloads constructor(
    var name: String,
    var tableName: String,
    var fields: List<Field>,
    var fileKeys: List<String>,
    var descendingKeys: Set<String> = emptySet(),
    var implicitWhere: String = "",
    var joinType: String = "",
    var joins: List<JoinMetadata> = emptyList()
) {
    /** A join logical file: read-only, its records are the join of [tableName] with the files of [joins]. */
    val isJoin: Boolean get() = joins.isNotEmpty()
}

/**
 * A join of a join logical file (a `JOIN` of the DDS with its `JFLD`s).
 * @property from the file on the left of the join: the primary file or one already joined.
 * @property to the file joined to it.
 * @property fields the join fields, `<field of from>=<field of to>`.
 * @property dupSeq the fields of `JDUPSEQ` of the DDS: the order of the records of [to] that match the same record of [from].
 */
data class JoinMetadata @JvmOverloads constructor(
    var from: String,
    var to: String,
    var fields: List<String>,
    var dupSeq: List<String> = emptyList()
)

/**
 * The metadata a file opened as [fileName] works with: a copy, so the file does not share a mutable
 * instance with the caller, where an empty [FileMetadata.tableName] defaults to the file name.
 */
fun FileMetadata.copyForOpen(fileName: String): FileMetadata =
    copy(tableName = tableName.ifEmpty { fileName.uppercase() }, fields = fields.toList(), fileKeys = fileKeys.toList(), descendingKeys = descendingKeys.toSet(), joins = joins.toList())
