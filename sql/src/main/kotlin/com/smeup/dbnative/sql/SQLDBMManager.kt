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

import com.smeup.dbnative.ConnectionConfig
import com.smeup.dbnative.DBManagerBaseImpl
import com.smeup.dbnative.log.LoggingKey
import com.smeup.dbnative.log.TelemetrySpan
import com.smeup.dbnative.model.FileMetadata
import com.smeup.dbnative.model.copyForOpen
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.util.*
import kotlin.system.measureTimeMillis

open class SQLDBMManager(override val connectionConfig: ConnectionConfig) : DBManagerBaseImpl<SQLQuery, ResultSet>() {

    private var sqlLog: Boolean = false
    private var connectionOpenedAt: Long = 0L

    open val dialect: SQLDialect by lazy {
        val enabled = connectionConfig.properties["reload.dialect.enabled"] != "false"
        // Passed through as-is (absent/non-numeric -> null); each SQLDialect implementation
        // decides what null (and a zero-or-negative value) means for itself.
        val pageSize = connectionConfig.properties["reload.dialect.pageSize"]?.toIntOrNull()
        if (enabled) SQLDialect.forUrl(connectionConfig.url, pageSize) else DefaultSQLDialect(pageSize)
    }

    protected val openedFiles = mutableListOf<SQLDBFile>()

    /** Writes deferred by the files of this connection, see [com.smeup.dbnative.file.DBFile.write]. */
    private val pendingWrites = PendingWrites(connectionConfig.properties["reload.write.batchSize"]?.toIntOrNull() ?: PendingWrites.DEFAULT_BATCH_SIZE)

    open val connection: Connection by lazy {
        logger?.logEvent(LoggingKey.connection, "Opening SQL connection on url ${connectionConfig.url}")
        val conn: Connection
        measureTimeMillis {
            connectionConfig.driver?.let {
                Class.forName(connectionConfig.driver)
            }

            val connectionProps = Properties()
            connectionProps["user"] = connectionConfig.user
            connectionProps["password"] = connectionConfig.password

            connectionConfig.properties.forEach {
                if (it.key != "user" && it.key != "password") {
                    connectionProps[it.key] = it.value
                }
            }
            conn = DriverManager.getConnection(connectionConfig.url, connectionProps)
        }.apply {
            connectionOpenedAt = System.currentTimeMillis()
            logger?.logEvent(LoggingKey.connection, "SQL connection successfully opened", this)
        }
        dialect.onConnectionOpened(conn)
        conn
    }

    override fun validateConfig() {
    }

    override fun close() = finishConnection(commit = true)

    override fun abort() = finishConnection(commit = false)

    private fun finishConnection(commit: Boolean) {
        if (!commit) pendingWrites.clear()
        openedFiles.forEach { it.close() }
        openedFiles.clear()
        dialect.onConnectionClosing(connection, commit)
        val lifetime = if (connectionOpenedAt > 0L) System.currentTimeMillis() - connectionOpenedAt else null
        logger?.logEvent(LoggingKey.connection, "Closing SQL connection on url ${connectionConfig.url}", lifetime)
        connection.close()
    }

    override fun openFile(name: String): SQLDBFile {
        require(this.existFile(name))
        return newFile(name, metadataOf(name))
    }

    override fun openFile(name: String, metadata: FileMetadata): SQLDBFile = newFile(name, metadata.copyForOpen(name))

    private fun newFile(name: String, metadata: FileMetadata) =
        SQLDBFile(name = name, fileMetadata = metadata, connection = connection, logger, dialect, pendingWrites)
            .also { openedFiles.add(it) }

    override fun closeFile(name: String) {
        val toClose = openedFiles.filter { it.name == name }
        openedFiles.removeAll(toClose)
        toClose.forEach { it.close() }
    }

    fun execute(sqlStatements: List<String>) {
        connection.createStatement().use { statement ->
            sqlStatements.forEach { sql ->
                println(sql)
                statement.addBatch(sql)
            }
            statement.executeBatch()
        }
    }

    override fun <T> executeQuery(query: SQLQuery, block: (ResultSet) -> T): T {
        val telemetrySpan = TelemetrySpan("EXECUTE QUERY Execution")
        logger?.logEvent(LoggingKey.execute_inquiry, "Preparing statement for query: ${query.query} with bindings: ${query.parameters}")

        val stmt: PreparedStatement
        measureTimeMillis {
            stmt = connection.prepareStatement(query.query)
            stmt.bind(query.parameters.map { it ?: "" })
        }.apply {
            logger?.logEvent(LoggingKey.execute_inquiry, "Statement prepared, executing query for statement", this)
        }

        return stmt.use {
            val rs: ResultSet
            measureTimeMillis {
                rs = stmt.executeQuery()
            }.apply {
                logger?.logEvent(LoggingKey.execute_inquiry, "Query successfully executed", this)
            }

            val result: T
            measureTimeMillis {
                result = rs.use { block(it) }
            }.apply {
                logger?.logEvent(LoggingKey.execute_inquiry, "Consumer completed", this)
            }

            telemetrySpan.endSpan()
            result
        }
    }

    /**
     * Executes a parameterized DML statement (INSERT / UPDATE / DELETE) and returns
     * the number of affected rows. The underlying [PreparedStatement] is always closed.
     */
    fun executeUpdate(query: SQLQuery): Int {
        val telemetrySpan = TelemetrySpan("EXECUTE UPDATE Execution")
        logger?.logEvent(
            LoggingKey.execute_update,
            "Preparing statement for update: ${query.query} with bindings: ${query.parameters}"
        )

        val stmt: PreparedStatement
        measureTimeMillis {
            stmt = connection.prepareStatement(query.query)
            stmt.bind(query.parameters.map { it ?: "" })
        }.apply {
            logger?.logEvent(LoggingKey.execute_update, "Statement prepared, executing update", this)
        }

        return stmt.use {
            val affectedRows: Int
            measureTimeMillis {
                affectedRows = stmt.executeUpdate()
            }.apply {
                logger?.logEvent(LoggingKey.execute_update, "Update successfully executed", this)
            }
            telemetrySpan.endSpan()
            affectedRows
        }
    }

    /**
     * WARNING: The caller is responsible for closing the returned [ResultSet] and the underlying
     * [PreparedStatement]. Failing to do so will cause resource leaks.
     * Prefer [executeQuery] with a lambda block instead — it handles cleanup automatically:
     *   executeQuery(query) { rs -> ... }
     */
    fun executeQuery(query: SQLQuery, resultSetType: Int, concurrency: Int): ResultSet {
        val telemetrySpan = TelemetrySpan("EXECUTE CURSOR QUERY Execution")
        logger?.logEvent(LoggingKey.execute_inquiry, "Preparing cursor query: ${query.query} with bindings: ${query.parameters}")
        val stmt: PreparedStatement
        measureTimeMillis {
            stmt = connection.prepareStatement(query.query, resultSetType, concurrency)
            stmt.bind(query.parameters.map { it ?: "" })
        }.apply {
            logger?.logEvent(LoggingKey.execute_inquiry, "Statement prepared", this)
        }
        val rs: ResultSet
        measureTimeMillis {
            rs = stmt.executeQuery()
        }.apply {
            logger?.logEvent(LoggingKey.execute_inquiry, "Cursor query executed", this)
        }
        telemetrySpan.endSpan()
        return rs
    }

    fun setSQLLog(on: Boolean) {
        sqlLog = on
    }

}