package com.smeup.dbnative.sql

import java.sql.Connection

/**
 * Inserts deferred by [SQLDBFile.write] (`deferrable = true`), kept until something needs the database to be
 * up to date: they are then sent as JDBC batches, one per run of consecutive records with the same statement,
 * in the order they were written.
 *
 * One instance per connection (a connection is used by one thread at a time), shared by all its files, so that an
 * access to any file sends what was written before. Disabled with a batch size of 1 or less.
 */
class PendingWrites(private val maxBatchSize: Int = DEFAULT_BATCH_SIZE) {
    companion object {
        const val DEFAULT_BATCH_SIZE = 500
    }

    private class Entry(val sql: String, val values: List<Any>)

    private val entries = ArrayList<Entry>()

    val enabled: Boolean get() = maxBatchSize > 1

    fun add(sql: String, values: List<Any>) {
        entries.add(Entry(sql, values))
    }

    fun isFull() = entries.size >= maxBatchSize

    fun clear() = entries.clear()

    /** Sends the deferred inserts, if any; nothing to do (and nothing allocated) when there are none. */
    fun flush(connection: Connection) {
        if (entries.isEmpty()) return
        val batch = entries.toList()
        entries.clear()
        var i = 0
        while (i < batch.size) {
            val sql = batch[i].sql
            connection.prepareStatement(sql).use { ps ->
                while (i < batch.size && batch[i].sql == sql) {
                    ps.bind(batch[i].values)
                    ps.addBatch()
                    i++
                }
                ps.executeBatch()
            }
        }
        if (!connection.autoCommit) connection.commit()
    }
}
