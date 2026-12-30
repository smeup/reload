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

package com.smeup.dbnative.sql


import com.smeup.dbnative.ConnectionProvider
import com.smeup.dbnative.file.DBFile
import com.smeup.dbnative.file.Record
import com.smeup.dbnative.file.Result
import com.smeup.dbnative.log.Logger
import com.smeup.dbnative.log.LoggingKey
import com.smeup.dbnative.log.NativeMethod
import com.smeup.dbnative.log.TelemetrySpan
import com.smeup.dbnative.model.FileMetadata
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import kotlin.system.measureTimeMillis

class SQLDBFile(
    override var name: String, override var fileMetadata: FileMetadata,
    var connection: Connection,
    override var logger: Logger? = null,
    private val dialect: SQLDialect = DefaultSQLDialect()
) : DBFile {

    private var preparedStatements: MutableMap<String, PreparedStatement> = mutableMapOf()
    private var resultSet: ResultSet? = null
    /** False when the current [resultSet] is known not to support positioned delete/update, see
     *  [SQLDialect.isResultSetUpdatable]; reset on every [executeQuery]. */
    private var resultSetUpdatable: Boolean = true
    private var actualRecord: Record? = null

    private var lastNativeMethod: NativeMethod? = null

    /** Whether this file's table actually has the `__RNN` convention column, probed once here via
     *  live JDBC metadata (not the RPG-side [fileMetadata]) - see [SQLDialect.requiresRrnColumn].
     *  Defaults to "missing" on any probe failure: the safe direction, since it only means the
     *  opportunistic RRN projection is skipped, never that a query fails. The failure itself is
     *  still logged so a broken probe doesn't masquerade as "no __RNN column". */
    private val hasRrnColumn: Boolean = try {
        !dialect.requiresRrnColumn() || connection.hasColumnCached(fileMetadata.tableName, "__RNN")
    } catch (e: Exception) {
        logEvent(LoggingKey.connection, "Failed to probe __RNN column on ${fileMetadata.tableName}, assuming absent: ${e.message}")
        false
    }

    /** Id of the session this file is bound to when its table is a *session table* (it has the
     *  [SESSION_ID_COLUMN] column, see [hasSessionColumnCached]), null for an ordinary table.
     *  The id comes from the active [ConnectionProvider] scope ([ReloadContext.sessionId]). Every
     *  statement of a session file is restricted to the rows of that session, WRITE stamps it.
     *
     *  Resolved lazily, at the first operation, not when the file is opened: an application may open a
     *  file before the table exists and create it afterwards (a work file created on demand, e.g. QTEMP
     *  emulation); deciding at open time would leave such a file unfiltered for good.
     *
     *  Unlike the `__RNN` probe it fails closed: when the probe fails, or when the table is a session table but no
     *  session is active, the operation fails, because carrying on would read (or write) the rows of every session.
     *  A failing probe cannot be told from "an ordinary table" and `lazy` would remember the wrong answer for the
     *  life of the file, so it is an error whether or not a session is bound. */
    private val sessionId: String? by lazy {
        val currentSessionId = ConnectionProvider.currentSessionIdOrNull()
        val isSessionTable = try {
            connection.hasSessionColumnCached(fileMetadata.tableName, SESSION_ID_COLUMN)
        } catch (e: Exception) {
            throw IllegalStateException(
                "Failed to probe $SESSION_ID_COLUMN column on ${fileMetadata.tableName}: ${e.message}", e
            )
        }
        when {
            !isSessionTable -> null
            currentSessionId == null -> throw IllegalStateException(
                "Table \"${fileMetadata.tableName}\" is a session table (it has the $SESSION_ID_COLUMN column) " +
                    "but no session id is bound to the current scope: use it inside ConnectionProvider.withScope " +
                    "passing a ReloadContext with the sessionId"
            )
            else -> currentSessionId
        }
    }

    private val adapter: Native2SQL by lazy { Native2SQL(this.fileMetadata, dialect, hasRrnColumn, sessionId) }

    init {
        // a join logical file whose metadata cannot be read fails when it is opened, not as an end of file at the first read
        if (fileMetadata.isJoin) {
            // DB2 for i has no __RNN column: its RRN() function gives the RRN of every table of the join
            if (dialect.requiresRrnColumn()) {
                fileMetadata.joins.forEach { join ->
                    require(connection.hasColumnCached(join.to, "__RNN")) {
                        "Join logical file ${fileMetadata.name}: the joined file ${join.to} has no __RNN column, the records cannot be ordered"
                    }
                }
            }
            adapter.checkJoin()
        }
    }

    private val storesNulCharacter = dialect.storesNulCharacter()

    /** [value] as the database can store it, see [SQLDialect.storesNulCharacter]. */
    private fun storable(value: String): String =
        if (storesNulCharacter || value.indexOf('\u0000') < 0) value else value.replace('\u0000', ' ')

    /** Same as [storable], for the keys: converted before they reach [adapter], which compares them with the records read. */
    private fun storableKeys(keys: List<String>): List<String> = if (storesNulCharacter) keys else keys.map { storable(it) }

    private var eof: Boolean = false
    private var rowsInCurrentPage: Int = 0

    private fun logEvent(loggingKey: LoggingKey, message: String, elapsedTime: Long? = null) =
        logger?.logEvent(loggingKey, message, elapsedTime, lastNativeMethod, fileMetadata.name)

    /** Same as above, but the message is built only when the event is going to be delivered. */
    private inline fun logEvent(loggingKey: LoggingKey, message: () -> String) {
        logger?.let { if (it.isEnabled(loggingKey)) it.logEvent(loggingKey, message(), null, lastNativeMethod, fileMetadata.name) }
    }


    override fun setll(key: String): Boolean {
        return setll(mutableListOf(key))
    }

    override fun setll(keys: List<String>): Boolean {
        lastNativeMethod = NativeMethod.setll
        logEvent(LoggingKey.native_access_method) { "Executing setll on keys $keys" }

        adapter.setPositioning(PositioningMethod.SETLL, storableKeys(keys))
        return true
    }

    override fun setgt(key: String): Boolean {
        return setgt(mutableListOf(key))
    }

    override fun setgt(keys: List<String>): Boolean {
        lastNativeMethod = NativeMethod.setgt
        logEvent(LoggingKey.native_access_method) { "Executing setgt on keys $keys" }

        adapter.setPositioning(PositioningMethod.SETGT, storableKeys(keys))
        return true
    }

    override fun setllFound(keys: List<String>): Boolean = positionFound(PositioningMethod.SETLL, keys)

    override fun setgtFound(keys: List<String>): Boolean = positionFound(PositioningMethod.SETGT, keys)

    /** One-row query of [Native2SQL.getPositionFoundSqlStatement], on its own statement: the read cursor is untouched. */
    private fun positionFound(method: PositioningMethod, keys: List<String>): Boolean {
        val (sql, values) = adapter.getPositionFoundSqlStatement(method, storableKeys(keys))
        logEvent(LoggingKey.read_data) { "Probing $method on keys $keys: $sql with bindings: $values" }
        val found: Boolean
        measureTimeMillis {
            val stm = preparedStatements.getOrPut(sql) { connection.prepareStatement(sql) }
            stm.bind(values)
            found = stm.executeQuery().use { it.next() }
        }.apply {
            logEvent(LoggingKey.read_data, "$method probe: found = $found", this)
        }
        return found
    }

    override fun chain(key: String): Result {
        return chain(mutableListOf(key))
    }

    override fun chain(keys: List<String>): Result {
        val telemetrySpan = TelemetrySpan("CHAIN Execution")
        lastNativeMethod = NativeMethod.chain
        logEvent(LoggingKey.native_access_method) { "Executing chain on keys $keys" }
        val recordBeforeChain = actualRecord
        adapter.setRead(ReadMethod.CHAIN, storableKeys(keys))
        val result: Result
        measureTimeMillis {
            executeQuery(adapter.getSQLStatement())
            result = readNextFromResultSet(true)
            if (result.record.isNotEmpty()) {
                actualRecord?.let { adapter.setChainedRecord(it) }
            } else {
                // not found: the file position stays where it was (IBM i), the next READ continues from there
                // (eof stays true for the caller of the CHAIN; the next read runs its query and resets it)
                adapter.chainNotFound(recordBeforeChain)
            }
        }.apply {
            logEvent(LoggingKey.native_access_method, "chain executed", this)
        }
        lastNativeMethod = null
        telemetrySpan.endSpan()

        if (result.record.isEmpty()) {
            result.indicatorHI = true
            result.indicatorEQ = false
        }

        return result
    }

    override fun read(): Result {
        val telemetrySpan = TelemetrySpan("READ Execution")
        lastNativeMethod = NativeMethod.read
        logEvent(LoggingKey.native_access_method, "Executing read")
        val read: Result
        var queryError = false
        measureTimeMillis {
            if (adapter.setRead(ReadMethod.READ)) {
                try {
                    executeQuery(adapter.getSQLStatement())
                } catch (e: Exception) {
                    queryError = true
                    logEvent(LoggingKey.native_access_method, "Query execution failed: " + e.message)
                }
            }
            read = readNextFromResultSet(false)
            read.indicatorLO = queryError
        }.apply {
            logEvent(LoggingKey.native_access_method, "read executed", this)
        }
        lastNativeMethod = null
        telemetrySpan.endSpan()
        return read
    }

    override fun readPrevious(): Result {
        val telemetrySpan = TelemetrySpan("READP Execution")
        lastNativeMethod = NativeMethod.readPrevious
        logEvent(LoggingKey.native_access_method, "Executing readPrevious")
        val read: Result
        var queryError = false
        measureTimeMillis {
            if (adapter.setRead(ReadMethod.READP)) {
                try {
                    executeQuery(adapter.getSQLStatement())
                } catch (e: Exception) {
                    queryError = true
                    logEvent(LoggingKey.native_access_method, "Query execution failed: " + e.message)
                }
            }
            read = readNextFromResultSet(false)
            read.indicatorLO = queryError
        }.apply {
            logEvent(LoggingKey.native_access_method, "readPrevious executed", this)
        }
        lastNativeMethod = null
        telemetrySpan.endSpan()
        return read
    }

    override fun readEqual(): Result {
        val telemetrySpan = TelemetrySpan("READE Execution")
        var result = Result()
        try {
            result = readEqual(adapter.getLastKeys())
        } catch (exc: Exception) {
            result.indicatorLO = true
        }
        telemetrySpan.endSpan()
        return result
    }

    override fun readEqual(key: String): Result {
        return readEqual(mutableListOf(key))
    }

    override fun readEqual(keys: List<String>): Result {
        lastNativeMethod = NativeMethod.readEqual
        logEvent(LoggingKey.native_access_method) { "Executing readEqual on keys $keys" }
        val read: Result
        var queryError = false
        measureTimeMillis {
            if (adapter.setRead(ReadMethod.READE, storableKeys(keys))) {
                try {
                    executeQuery(adapter.getSQLStatement())
                } catch (e: Exception) {
                    queryError = true
                    logEvent(LoggingKey.native_access_method, "Query execution failed: " + e.message)
                }
            }
            read = readNextFromResultSet(true)
            read.indicatorLO = queryError
        }.apply {
            logEvent(LoggingKey.native_access_method, "readEqual executed", this)
        }
        lastNativeMethod = null
        return read
    }


    override fun readPreviousEqual(): Result {
        return readPreviousEqual(adapter.getLastKeys())
    }

    override fun readPreviousEqual(key: String): Result {
        return readPreviousEqual(mutableListOf(key))
    }

    override fun readPreviousEqual(keys: List<String>): Result {
        lastNativeMethod = NativeMethod.readPreviousEqual
        val telemetrySpan = TelemetrySpan("READPE Execution")
        logEvent(LoggingKey.native_access_method) { "Executing readPreviousEqual on keys $keys" }
        val read: Result
        var queryError = false
        measureTimeMillis {
            if (adapter.setRead(ReadMethod.READPE, storableKeys(keys))) {
                try {
                    executeQuery(adapter.getSQLStatement())
                } catch (e: Exception) {
                    queryError = true
                    logEvent(LoggingKey.native_access_method, "Query execution failed: " + e.message)
                }
            }
            read = readNextFromResultSet(true)
            read.indicatorLO = queryError
        }.apply {
            logEvent(LoggingKey.native_access_method, "readPreviousEqual executed", this)
        }
        lastNativeMethod = null
        telemetrySpan.endSpan()
        return read
    }

    override fun write(record: Record): Result {
        requireNotJoin("WRITE")
        lastNativeMethod = NativeMethod.write
        val telemetrySpan = TelemetrySpan("WRITE Execution")
        logEvent(LoggingKey.native_access_method) {
            "Executing write for record $record: with autocommit=${connection.autoCommit}"
        }
        measureTimeMillis {
            // TODO: manage errors
            // a session table row is always stamped with the id of the current session, whatever the caller sent
            val toInsert = sessionId?.let { sid -> record.duplicate().also { it[SESSION_ID_COLUMN] = sid } } ?: record
            val sql = fileMetadata.tableName.insertSQL(toInsert)
            connection.prepareStatement(sql).use { it ->
                it.bind(toInsert.values.map { value -> storable(value) })
                it.execute()
            }
        }.apply {
            logEvent(LoggingKey.native_access_method, "write executed", this)
        }
        lastNativeMethod = null
        telemetrySpan.endSpan()
        if (!connection.autoCommit) connection.commit()
        return Result(record)
    }

    /*
    override fun update(record: Record): Result {
        lastNativeMethod = NativeMethod.update
        logEvent(LoggingKey.native_access_method, "Executing write for record $record: with autocommit=${connection.autoCommit}")
        measureTimeMillis {
            // TODO: manage errors
            val sql = fileMetadata.tableName.updateSQL(record)
            connection.prepareStatement(sql).use { it ->
                it.bind(record.values.map { it })
                it.execute()
            }
        }.apply {
            logEvent(LoggingKey.native_access_method, "update executed", this)
        }
        lastNativeMethod = null
        return Result(record)
    }
    */

    override fun update(record: Record): Result {
        requireNotJoin("UPDATE")
        require(getResultSet() != null) {
            "Positioning required before update "
        }
        val telemetrySpan = TelemetrySpan("UPDATE Execution")
        lastNativeMethod = NativeMethod.update
        logEvent(LoggingKey.native_access_method) {
            "Executing update record $actualRecord to $record with autocommit=${connection.autoCommit}"
        }
        measureTimeMillis {
            // record before update is "actualRecord"
            // record post update will be "record"
            var atLeastOneFieldChanged = false
            val changedFields = linkedMapOf<String, String>()
            actualRecord?.forEach {
                // actualRecord carries RRN_COLUMN (kept for getResumeSqlStatement/lastReadMatchRecord
                // on the *next* read - see readNextFromResultSet) even for a keyed file, on dialects
                // that project a direct RRN expression. It isn't a real column: the caller's record
                // never has it, and the ResultSet has no updatable "RRN__" to write to either.
                if (it.key == RRN_COLUMN) return@forEach
                val fieldValue = storable(record.getValue(it.key))
                if (fieldValue != it.value) {
                    atLeastOneFieldChanged = true
                    changedFields[it.key] = fieldValue
                }
            } ?: logEvent(LoggingKey.native_access_method, "No previous read executed, nothing to update")
            if (atLeastOneFieldChanged) {
                if (!resultSetUpdatable) {
                    updateByRrn(changedFields)
                } else try {
                    val rs = this.getResultSet()
                    changedFields.forEach { (column, value) -> rs?.updateObject(column, value) }
                    rs?.updateRow()
                } catch (e: SQLException) {
                    if (!dialect.isReadOnlyCursorError(e)) throw withSelectOmitContext(e)
                    resultSetUpdatable = false
                    updateByRrn(changedFields, e)
                }
            }
        }.apply {
            logEvent(LoggingKey.native_access_method, "update executed", this)
        }
        lastNativeMethod = null
        telemetrySpan.endSpan()
        if (!connection.autoCommit) connection.commit()
        return Result(record)
    }


    override fun delete(record: Record): Result {
        requireNotJoin("DELETE")
        lastNativeMethod = NativeMethod.delete
        val telemetrySpan = TelemetrySpan("DELETE Execution")
        logEvent(LoggingKey.native_access_method) {
            "Executing delete for current record $actualRecord with autocommit=${connection.autoCommit}"
        }
        measureTimeMillis {
            if (actualRecord != null) {
                if (!resultSetUpdatable) {
                    deleteByRrn()
                } else try {
                    this.getResultSet()?.deleteRow()
                } catch (e: SQLException) {
                    if (!dialect.isReadOnlyCursorError(e)) throw e
                    resultSetUpdatable = false
                    deleteByRrn(e)
                }
            } else {
                logEvent(LoggingKey.native_access_method, "No previous read executed, nothing to delete")
            }
        }.apply {
            logEvent(LoggingKey.native_access_method, "delete executed", this)
        }
        lastNativeMethod = null
        telemetrySpan.endSpan()
        if (!connection.autoCommit) connection.commit()
        return Result(record)
    }

    /** A join logical file is read-only, as on IBM i: its records are not records of a table. */
    private fun requireNotJoin(operation: String) {
        if (fileMetadata.isJoin) {
            throw UnsupportedOperationException("$operation refused: ${fileMetadata.name} is a join logical file, it is read-only")
        }
    }

    private fun currentRrn(cause: SQLException?): Long =
        actualRecord?.get(RRN_COLUMN)?.trim()?.toLongOrNull()
            ?: throw cause ?: IllegalStateException("Current record has no RRN, cannot delete/update it on a read-only cursor")

    /** Fallback for a read-only cursor: searched DELETE of the current row, identified by its RRN
     *  (always projected by the read query when [hasRrnColumn]; otherwise the original error is rethrown). */
    private fun deleteByRrn(cause: SQLException? = null) {
        val rrn = currentRrn(cause)
        val sql = "DELETE FROM \"${fileMetadata.tableName}\" WHERE ${dialect.rrnSelectExpression("\"${fileMetadata.tableName}\"")} = ?" +
                sessionFilterSql()
        logEvent(LoggingKey.native_access_method) { "Cursor is read-only, falling back to: $sql with RRN $rrn" }
        connection.prepareStatement(sql).use {
            it.setLong(1, rrn)
            sessionId?.let { sid -> it.setObject(2, sid) }
            it.executeUpdate()
        }
    }

    /** ` AND "__SID" = ?` for a session table (to be bound last), empty otherwise. */
    private fun sessionFilterSql(): String = if (sessionId == null) "" else " AND \"$SESSION_ID_COLUMN\" = ?"

    /** Same as [deleteByRrn], for UPDATE of the changed columns. */
    private fun updateByRrn(changedFields: Map<String, String>, cause: SQLException? = null) {
        val rrn = currentRrn(cause)
        val table = "\"${fileMetadata.tableName}\""
        val sql = "UPDATE $table SET " + changedFields.keys.joinToString(", ") { "\"$it\" = ?" } +
                " WHERE ${dialect.rrnSelectExpression(table)} = ?" + sessionFilterSql()
        logEvent(LoggingKey.native_access_method) { "Cursor is read-only, falling back to: $sql with RRN $rrn" }
        connection.prepareStatement(sql).use { ps ->
            changedFields.values.forEachIndexed { i, v -> ps.setObject(i + 1, v) }
            ps.setLong(changedFields.size + 1, rrn)
            sessionId?.let { sid -> ps.setObject(changedFields.size + 2, sid) }
            ps.executeUpdate()
        }
    }

    /** A positioned UPDATE refused on a file with select/omit and no `__RNN` column (so no update by RRN either):
     *  some engines (HSQLDB) refuse a cursor update of a column the WHERE of the rules reads. Says why, keeping the
     *  engine error as cause; any other error is returned as it is. */
    private fun withSelectOmitContext(e: SQLException): SQLException =
        if (fileMetadata.implicitWhere.isBlank() || hasRrnColumn) e
        else SQLException(
            "UPDATE of ${fileMetadata.name} (table ${fileMetadata.tableName}) refused: the file has select/omit rules " +
                "(implicitWhere) and its table has no __RNN column, so the record can be updated neither by RRN nor, " +
                "on this database, through the cursor (${e.message})",
            e.sqlState, e.errorCode, e
        )

    private fun executeQuery(sqlAndValues: Pair<String, List<String>>) {
        executeQuery(sqlAndValues.first, sqlAndValues.second)
    }

    private fun executeQuery(sql: String, values: List<String>) {
        eof = false
        rowsInCurrentPage = 0
        // select/omit: an UPDATE may change the columns of the rules, which some engines do not allow through a
        // cursor whose WHERE reads them (HSQLDB: "attempt to assign to non-updatable column"); by RRN it always goes
        resultSetUpdatable = dialect.isResultSetUpdatable(sql) && !(hasRrnColumn && fileMetadata.implicitWhere.isNotBlank())
        closeResultSet()
        logEvent(LoggingKey.execute_inquiry) { "Preparing statement for query: $sql with bingings: $values" }
        val stm: PreparedStatement
        measureTimeMillis {
            stm = preparedStatements.getOrPut(sql) {
                connection.prepareStatement(
                    sql,
                    ResultSet.TYPE_FORWARD_ONLY,
                    ResultSet.CONCUR_UPDATABLE
                ).also { ps -> dialect.fetchSize()?.let { ps.fetchSize = it } }
            }
            stm.bind(values)
        }.apply {
            logEvent(LoggingKey.execute_inquiry, "Statement prepared, executing query for statement", this)
        }
        measureTimeMillis {
            resultSet = stm.executeQuery()
        }.apply {
            logEvent(LoggingKey.execute_inquiry, "Query succesfully executed", this)
        }
    }


    private fun readNextFromResultSet(exitOnUnmatch: Boolean): Result {
        var found = false
        var result = Result(resultSet.toValues())
        var count = 0
        while (!found && !eof) {
            count++
            if (result.record.isEmpty()) {
                val pageSize = adapter.pageSize()
                val canResumeNextPage = adapter.isPaged() && actualRecord != null &&
                        pageSize != null && rowsInCurrentPage == pageSize
                if (canResumeNextPage) {
                    logEvent(LoggingKey.read_data) { "Page of $pageSize rows exhausted, fetching next page" }
                    executeQuery(adapter.getResumeSqlStatement(actualRecord!!))
                    result = Result(resultSet.toValues())
                } else {
                    eof = true
                    result.indicatorEQ = true
                    closeResultSet()
                    logEvent(LoggingKey.read_data, "No more record to read")
                }
            }
            else if (adapter.lastReadMatchRecord(result.record)) {
                logEvent(LoggingKey.read_data) { "Record read: ${result.record}" }
                // actualRecord (used by getResumeSqlStatement/lastReadMatchRecord on the *next*
                // call) must keep RRN_COLUMN - only the Result handed back to the RPG side has it
                // stripped, so it never leaks into the RPG-visible field set.
                actualRecord = result.record.duplicate()
                result.rrn = adapter.takeRrn(result.record)?.trim()?.toLongOrNull()
                rowsInCurrentPage++
                eof = false
                found = true
            } else {
                rowsInCurrentPage++
                logEvent(LoggingKey.read_data) { "Readed records: ${count}" }
                if (exitOnUnmatch) {
                    eof = true
                    found = false
                    result = Result()
                    result.indicatorEQ = true
                } else {
                    result = Result(resultSet.toValues())
                }
            }
        }
        return result
    }

    private fun closeResultSet() {
        resultSet.closeIfOpen()
        resultSet = null
    }

    override fun eof() = eof


    override fun equal(): Boolean {
        logEvent(LoggingKey.read_data, "Read current record for equal")
        lastNativeMethod = NativeMethod.equal
        val result: Boolean
        if (adapter.isLastOperationSet()) {
            measureTimeMillis {
                executeQuery(adapter.getReadSqlStatement())
                result = resultSet?.next() ?: false
            }.apply {
                logEvent(LoggingKey.read_data, "Record for equal read", this)
            }
        } else {
            result = false
        }
        lastNativeMethod = null
        return result
    }

    private fun getResultSet(): ResultSet? {
        return this.resultSet
    }

    /**
     * Forgets the position: the next READ starts from the beginning of the file, as after a CLOSE/OPEN.
     * Prepared statements are kept, they do not depend on the position.
     */
    override fun resetPosition() {
        closeResultSet()
        adapter.clear()
        eof = false
        actualRecord = null
        rowsInCurrentPage = 0
    }

    override fun close() {
        closeResultSet()
        preparedStatements.values.forEach { it.close() }
    }
}