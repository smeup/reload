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

/**
 * Join logical files with several records per key: one header with several details, and two headers with the same key.
 * Expected values are the output of the same reads on IBM i (V7R5, srvlab01, 2026-12-21): join logicals P24J1 (no
 * JDUPSEQ) and P24J2 (JDUPSEQ(DLINE)) of P24HDR (HID, HCUST) and P24DET (DOID, DLINE, DITEM), JFLD(HID DOID), keyed HID.
 * Program RPGPROOF24 in smeuperp docs/ibmi-proof. The records with the same key come in the order of the RRN of the
 * primary file, then of the JDUPSEQ fields, then of the RRN of the detail (arrival order); READP is the reverse.
 * Every check runs with pages of 1 and of 2 rows: a read that goes on after a page must not skip nor repeat a record.
 * Each record is shown HID/DLINE/DITEM/HCUST and the RRN of the header.
 */
class SQLJoinLogicalDuplicatesTest {

    companion object {
        private lateinit var base: SQLDBMManager
        private lateinit var managers: Map<Int, SQLDBMManager>

        private val fields = listOf(
            Field("HID", numeric = true), Field("HCUST"),
            Field("DLINE", numeric = true, joinRef = "P24DET"), Field("DITEM", joinRef = "P24DET")
        )

        @BeforeClass
        @JvmStatic
        fun setUp() {
            base = dbManagerForTest()
            base.connection.createStatement().use {
                it.execute(
                    "CREATE TABLE \"P24HDR\" (\"__RNN\" BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1) PRIMARY KEY, " +
                        "\"HID\" DECIMAL(5, 0), \"HCUST\" CHAR(5))"
                )
                it.execute(
                    "CREATE TABLE \"P24DET\" (\"__RNN\" BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1) PRIMARY KEY, " +
                        "\"DOID\" DECIMAL(5, 0), \"DLINE\" DECIMAL(3, 0), \"DITEM\" CHAR(5))"
                )
            }
            managers = listOf(1, 2).associateWith { size ->
                object : SQLDBMManager(base.connectionConfig) {
                    override val dialect: SQLDialect = DefaultSQLDialect(pageSize = size)
                }
            }
            val noSeq = listOf(JoinMetadata("P24HDR", "P24DET", listOf("HID=DOID")))
            val seq = listOf(JoinMetadata("P24HDR", "P24DET", listOf("HID=DOID"), dupSeq = listOf("DLINE")))
            managers.values.forEach { manager ->
                manager.registerMetadata(FileMetadata("P24J1", "P24HDR", fields, listOf("HID"), joinType = "INNER", joins = noSeq), true)
                manager.registerMetadata(FileMetadata("P24J2", "P24HDR", fields, listOf("HID"), joinType = "INNER", joins = seq), true)
                manager.registerMetadata(FileMetadata("P24J3", "P24HDR", fields, listOf("HID"), joinType = "LEFT", joins = seq), true)
            }
        }

        @AfterClass
        @JvmStatic
        fun tearDown() {
            managers.values.forEach { it.close() }
            base.close()
            destroyDatabase()
        }
    }

    private var firstRrn = 0L

    /** Headers 3, 1, 1 (a second header with the key 1), 2; details 1/3/D, 1/1/A, 9/1/Z, 1/2/B, 2/1/C, 1/4/E. */
    private fun load() {
        base.connection.createStatement().use {
            it.executeUpdate("DELETE FROM \"P24HDR\"")
            it.executeUpdate("DELETE FROM \"P24DET\"")
            listOf("3,C003", "1,C001", "1,C01B", "2,C002").forEach { r ->
                val (id, cust) = r.split(",")
                it.executeUpdate("INSERT INTO \"P24HDR\" (\"HID\", \"HCUST\") VALUES ($id, '$cust')")
            }
            listOf("1,3,D", "1,1,A", "9,1,Z", "1,2,B", "2,1,C", "1,4,E").forEach { r ->
                val (id, line, item) = r.split(",")
                it.executeUpdate("INSERT INTO \"P24DET\" (\"DOID\", \"DLINE\", \"DITEM\") VALUES ($id, $line, '$item')")
            }
            it.executeQuery("SELECT MIN(\"__RNN\") FROM \"P24HDR\"").use { rs -> rs.next(); firstRrn = rs.getLong(1) }
        }
    }

    private fun Result.show(): String =
        if (record.isEmpty()) "EOF" else
            listOf("HID", "DLINE", "DITEM", "HCUST").joinToString("/") { record[it]!!.trim() } + "/" + (rrn!! - firstRrn + 1)

    private fun DBFile.all(op: DBFile.() -> Result): List<String> {
        val out = mutableListOf<String>()
        repeat(15) {
            val v = op().show()
            out += v
            if (v == "EOF") return out
        }
        return out
    }

    private fun chain(file: DBFile, key: Int) = file.chain(key.toString()).show().let { if (it == "EOF") "NF" else it }

    private fun check(file: String, label: String, expected: String, ops: DBFile.() -> List<String>) {
        managers.forEach { (size, manager) ->
            load()
            val dbFile = manager.openFile(file)
            try {
                assertEquals(expected, dbFile.ops().joinToString(" "), "$file $label (pages of $size)")
            } finally {
                manager.closeFile(file)
            }
        }
    }

    private val j1Read = "1/3/D/C001/2 1/1/A/C001/2 1/2/B/C001/2 1/4/E/C001/2 1/3/D/C01B/3 1/1/A/C01B/3 1/2/B/C01B/3 1/4/E/C01B/3"
    private val j2Read = "1/1/A/C001/2 1/2/B/C001/2 1/3/D/C001/2 1/4/E/C001/2 1/1/A/C01B/3 1/2/B/C01B/3 1/3/D/C01B/3 1/4/E/C01B/3"

    private fun reads(file: String, read: String, chained: String, reverse: String, afterChain: String) {
        check(file, "T01 READ", "$read 2/1/C/C002/4 EOF") { all { read() } }
        check(file, "T02 CHAIN 1 2 9 3", "$chained 2/1/C/C002/4 NF NF") { listOf(1, 2, 9, 3).map { chain(this, it) } }
        check(file, "T03 SETLL 1 READE 1", "$read EOF") { setll("1"); all { readEqual("1") } }
        check(file, "T04 SETGT HIVAL READP", "2/1/C/C002/4 $reverse EOF") { setgt("99999"); all { readPrevious() } }
        check(file, "T05 CHAIN 1 then READ", "$afterChain 2/1/C/C002/4 EOF") { chain("1"); all { read() } }
        // %FOUND after SETLL/SETGT: header 3 has no detail, so the inner join has no record at or after 3
        check(file, "T06 FOUND SETLL 3, SETGT 2, SETLL 1, SETGT 9", "N N Y N") {
            listOf(setllFound(listOf("3")), setgtFound(listOf("2")), setllFound(listOf("1")), setgtFound(listOf("9")))
                .map { if (it) "Y" else "N" }
        }
    }

    @Test
    fun withoutJdupseqTheDetailsComeInArrivalOrder() = reads(
        "P24J1", j1Read, "1/3/D/C001/2",
        "1/4/E/C01B/3 1/2/B/C01B/3 1/1/A/C01B/3 1/3/D/C01B/3 1/4/E/C001/2 1/2/B/C001/2 1/1/A/C001/2 1/3/D/C001/2",
        "1/1/A/C001/2 1/2/B/C001/2 1/4/E/C001/2 1/3/D/C01B/3 1/1/A/C01B/3 1/2/B/C01B/3 1/4/E/C01B/3"
    )

    @Test
    fun withJdupseqTheDetailsComeInTheOrderOfItsFields() = reads(
        "P24J2", j2Read, "1/1/A/C001/2",
        "1/4/E/C01B/3 1/3/D/C01B/3 1/2/B/C01B/3 1/1/A/C01B/3 1/4/E/C001/2 1/3/D/C001/2 1/2/B/C001/2 1/1/A/C001/2",
        "1/2/B/C001/2 1/3/D/C001/2 1/4/E/C001/2 1/1/A/C01B/3 1/2/B/C01B/3 1/3/D/C01B/3 1/4/E/C01B/3"
    )

    /** Not on IBM i: the same order as P24J2 and, for the header 3 without details, its record with the defaults. */
    @Test
    fun leftJoinWithJdupseqKeepsTheOrderAndAddsTheHeadersWithoutDetails() {
        check("P24J3", "READ", "$j2Read 2/1/C/C002/4 3/0//C003/1 EOF") { all { read() } }
    }
}
