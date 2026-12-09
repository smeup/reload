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

package com.smeup.dbnative.file

import com.smeup.dbnative.log.Logger
import com.smeup.dbnative.model.FileMetadata

/**
 * DBFile is an abstraction of table or view (in sql database) or document (in nosql database).
 * */
interface DBFile: AutoCloseable {
    var name: String
    var fileMetadata: FileMetadata
    var logger: Logger?

    // Control functions
    fun eof(): Boolean
    fun equal(): Boolean

    // Pointing functions
    fun setll(key: String): Boolean
    fun setll(keys: List<String>): Boolean
    fun setgt(key: String): Boolean
    fun setgt(keys: List<String>): Boolean


    // Read functions
    fun chain(key: String): Result
    fun chain(keys: List<String>): Result

    fun read(): Result
    fun readPrevious(): Result

    fun readEqual(): Result
    fun readEqual(key: String): Result
    fun readEqual(keys: List<String>): Result

    fun readPreviousEqual(): Result
    fun readPreviousEqual(key: String): Result
    fun readPreviousEqual(keys: List<String>): Result

    // Write functions
    fun write(record: Record): Result

    /**
     * Same as [write], but the caller declares that it does not need the outcome of this write before its next
     * operation on any file (for instance an RPG WRITE with no error indicator): an implementation MAY then keep the
     * record and send it later, together with other deferred ones (e.g. as a JDBC batch). A deferred record is always
     * sent before any read, positioning, update or delete on any file of the same connection, before [close], and
     * when the connection is closed, so what is read afterwards is what a plain [write] would have produced. An error
     * of a deferred write is reported by the operation that triggers the sending, not by this call.
     * Default: not deferred, i.e. exactly [write].
     */
    fun write(record: Record, deferrable: Boolean): Result = write(record)

    // Update functions
    fun update(record: Record): Result

    // Delete functions
    fun delete(record: Record): Result

    /**
     * Forgets the current position and the state of the last operation, so the next sequential read starts from the
     * beginning of the file, as after a CLOSE followed by an OPEN. Unlike [close] the file stays usable and its
     * resources (e.g. prepared statements) are kept: it is cheap. Default: nothing to forget.
     */
    fun resetPosition() {}

    override fun close() {}
}