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

import com.smeup.dbnative.file.DBFile
import com.smeup.dbnative.file.Record
import com.smeup.dbnative.file.RecordField
import com.smeup.dbnative.file.Result
import com.smeup.dbnative.model.Field
import com.smeup.dbnative.model.FileMetadata
import com.smeup.dbnative.model.JoinMetadata
import com.smeup.dbnative.sql.utils.dbManagerForTest
import com.smeup.dbnative.sql.utils.destroyDatabase
import org.junit.AfterClass
import org.junit.BeforeClass
import org.junit.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * Join logical files ([FileMetadata.joins]): the records of the primary file joined to the ones of another file, read
 * in the key order of the primary file. Expected values are the output of the same reads on IBM i (V7R5, srvlab01,
 * 2026-12-18): join logicals P23J1 (inner) and P23J2 (JDFTVAL) of the physical files P23HDR (HID 5S0, HCUST 5A) and
 * P23DET (DOID 5S0, DLINE 3S0, DITEM 5A), JFLD(HID DOID), keyed HID. Program RPGPROOF23 in smeuperp docs/ibmi-proof.
 * Here DOID is unique; the files with several records per key are in SQLJoinLogicalDuplicatesTest.
 * Every record is listed as HID/DLINE/DITEM/HCUST and the RRN, which on IBM i is the one of the primary file.
 */
class SQLJoinLogicalTest {

    companion object {
        private lateinit var base: SQLDBMManager
        private lateinit var manager: SQLDBMManager

        private val fields = listOf(
            Field("HID", numeric = true), Field("HCUST"),
            Field("DLINE", numeric = true, joinRef = "P23DET"), Field("DITEM", joinRef = "P23DET")
        )

        @BeforeClass
        @JvmStatic
        fun setUp() {
            base = dbManagerForTest()
            base.connection.createStatement().use {
                it.execute(
                    "CREATE TABLE \"P23HDR\" (\"__RNN\" BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1) PRIMARY KEY, " +
                        "\"HID\" DECIMAL(5, 0), \"HCUST\" CHAR(5))"
                )
                it.execute(
                    "CREATE TABLE \"P23DET\" (\"__RNN\" BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1) PRIMARY KEY, " +
                        "\"DOID\" DECIMAL(5, 0), \"DLINE\" DECIMAL(3, 0), \"DITEM\" CHAR(5))"
                )
            }
            manager = object : SQLDBMManager(base.connectionConfig) {
                override val dialect: SQLDialect = DefaultSQLDialect(pageSize = 2)
            }
            val join = listOf(JoinMetadata("P23HDR", "P23DET", listOf("HID=DOID")))
            manager.registerMetadata(FileMetadata("P23J1", "P23HDR", fields, listOf("HID"), joinType = "INNER", joins = join), true)
            manager.registerMetadata(FileMetadata("P23J2", "P23HDR", fields, listOf("HID"), joinType = "LEFT", joins = join), true)
        }

        @AfterClass
        @JvmStatic
        fun tearDown() {
            manager.close()
            base.close()
            destroyDatabase()
        }
    }

    /** Headers 3, 1, 2 (RRN 1, 2, 3); details of 9 (no header), 2, 1; so 3 has no detail. */
    private fun load() {
        base.connection.createStatement().use {
            it.executeUpdate("DELETE FROM \"P23HDR\"")
            it.executeUpdate("DELETE FROM \"P23DET\"")
            listOf("3,C003", "1,C001", "2,C002").forEach { r ->
                val (id, cust) = r.split(",")
                it.executeUpdate("INSERT INTO \"P23HDR\" (\"HID\", \"HCUST\") VALUES ($id, '$cust')")
            }
            listOf("9,1,Z", "2,1,C", "1,1,A").forEach { r ->
                val (id, line, item) = r.split(",")
                it.executeUpdate("INSERT INTO \"P23DET\" (\"DOID\", \"DLINE\", \"DITEM\") VALUES ($id, $line, '$item')")
            }
            it.executeQuery("SELECT MIN(\"__RNN\") FROM \"P23HDR\"").use { rs -> rs.next(); firstRrn = rs.getLong(1) }
        }
    }

    /** The RRN of the first header loaded: the identity keeps growing across the loads, the RRN shown starts from 1. */
    private var firstRrn = 0L

    private fun Result.show(): String =
        if (record.isEmpty()) "EOF" else
            listOf("HID", "DLINE", "DITEM", "HCUST").joinToString("/") { record[it]!!.trim() } + "/" + (rrn!! - firstRrn + 1)

    private fun DBFile.all(op: DBFile.() -> Result): List<String> {
        val out = mutableListOf<String>()
        repeat(10) {
            val v = op().show()
            out += v
            if (v == "EOF") return out
        }
        return out
    }

    private fun check(file: String, label: String, expected: String, ops: DBFile.() -> List<String>) {
        load()
        val dbFile = manager.openFile(file)
        try {
            assertEquals(expected, dbFile.ops().joinToString(" "), "$file $label")
        } finally {
            manager.closeFile(file)
        }
    }

    @Test
    fun innerJoin() {
        check("P23J1", "READ", "1/1/A/C001/2 2/1/C/C002/3 EOF") { all { read() } }
        check("P23J1", "CHAIN 1 2 3", "1/1/A/C001/2 2/1/C/C002/3 EOF") { listOf(1, 2, 3).map { chain(it.toString()).show() } }
        check("P23J1", "SETLL 1 READE 1", "1/1/A/C001/2 EOF") { setll("1"); all { readEqual("1") } }
        check("P23J1", "SETGT *HIVAL READP", "2/1/C/C002/3 1/1/A/C001/2 EOF") { setgt("99999"); all { readPrevious() } }
    }

    @Test
    fun leftJoinReadsTheRecordsWithoutMatchWithDefaultValues() {
        check("P23J2", "READ", "1/1/A/C001/2 2/1/C/C002/3 3/0//C003/1 EOF") { all { read() } }
        check("P23J2", "CHAIN 1 2 3", "1/1/A/C001/2 2/1/C/C002/3 3/0//C003/1") { listOf(1, 2, 3).map { chain(it.toString()).show() } }
        check("P23J2", "SETGT *HIVAL READP", "3/0//C003/1 2/1/C/C002/3 1/1/A/C001/2 EOF") { setgt("99999"); all { readPrevious() } }
    }

    @Test
    fun aJoinLogicalFileIsReadOnly() {
        load()
        val file = manager.openFile("P23J1")
        try {
            val record = Record(RecordField("HID", "7"), RecordField("HCUST", "C007"), RecordField("DLINE", "1"), RecordField("DITEM", "X"))
            assertFailsWith<UnsupportedOperationException> { file.write(record) }
            assertFailsWith<UnsupportedOperationException> { file.update(record) }
            assertFailsWith<UnsupportedOperationException> { file.delete(record) }
        } finally {
            manager.closeFile("P23J1")
        }
    }
}
