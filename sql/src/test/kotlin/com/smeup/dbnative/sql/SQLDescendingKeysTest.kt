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
import com.smeup.dbnative.sql.utils.dbManagerForTest
import com.smeup.dbnative.sql.utils.destroyDatabase
import org.junit.AfterClass
import org.junit.BeforeClass
import org.junit.Test
import kotlin.test.assertEquals

/**
 * Keys declared `DESCEND` in the DDS. Expected values are the output of the same operations run on IBM i (V7R5, srvlab01,
 * 2026-12-16) on the physical file P17FILE (KA 5S0, KC 3S0, VV 3A) and its logicals P17L1 (KA DESCEND, KC; the shape of
 * MUDB042L: F§D04C DESCEND, F§D04A) and P17L2 (KA, KC DESCEND), both FIFO: programs RPGPROOF17 / RPGPROOF18 in
 * smeuperp docs/ibmi-proof. Rows written in this arrival order: 200/10/R1, 100/20/R2, 300/10/R3, 200/30/R4, 200/10/R5
 * (duplicate of R1), 100/10/R6, 300/20/R7. Each check lists the VV of the records read, EOF for end of file or record
 * not found.
 *
 * Every check runs with pages of 2 rows (the reads go on across pages and through the duplicates 200/10) and with the
 * default and the PostgreSQL dialects.
 */
class SQLDescendingKeysTest {

    companion object {
        private const val TABLE = "P17FILE"
        private const val L1 = "P17L1"
        private const val L2 = "P17L2"
        private const val PF = "P17FILE_PF"
        private const val L0 = "P17L0"
        private lateinit var base: SQLDBMManager
        private lateinit var managers: Map<String, SQLDBMManager>

        @BeforeClass
        @JvmStatic
        fun setUp() {
            base = dbManagerForTest()
            base.connection.createStatement().use {
                it.execute(
                    "CREATE TABLE \"$TABLE\" (\"__RNN\" BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1) PRIMARY KEY, " +
                        "\"KA\" DECIMAL(5, 0), \"KC\" DECIMAL(3, 0), \"VV\" CHAR(3))"
                )
            }
            listOf(Triple(200, 10, "R1"), Triple(100, 20, "R2"), Triple(300, 10, "R3"), Triple(200, 30, "R4"),
                Triple(200, 10, "R5"), Triple(100, 10, "R6"), Triple(300, 20, "R7")).forEach { (ka, kc, vv) ->
                base.connection.prepareStatement("INSERT INTO \"$TABLE\" (\"KA\", \"KC\", \"VV\") VALUES (?, ?, ?)").use {
                    it.setInt(1, ka); it.setInt(2, kc); it.setString(3, vv); it.executeUpdate()
                }
            }
            managers = mapOf(
                "default" to object : SQLDBMManager(base.connectionConfig) {
                    override val dialect: SQLDialect = DefaultSQLDialect(pageSize = 2)
                },
                "postgresql" to object : SQLDBMManager(base.connectionConfig) {
                    override val dialect: SQLDialect = PostgreSQLDialect(pageSize = 2)
                }
            )
            val fields = listOf(Field("KA", numeric = true), Field("KC", numeric = true), Field("VV"))
            managers.values.forEach {
                it.registerMetadata(FileMetadata(L1, TABLE, fields, listOf("KA", "KC"), setOf("KA")), true)
                it.registerMetadata(FileMetadata(L2, TABLE, fields, listOf("KA", "KC"), setOf("KC")), true)
                it.registerMetadata(FileMetadata(PF, TABLE, fields, emptyList()), true)
                it.registerMetadata(FileMetadata(L0, TABLE, fields, listOf("KA", "KC")), true)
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

    private fun Result.vv(): String = if (record.isEmpty()) "EOF" else record["VV"]!!.trim()

    private fun DBFile.all(op: DBFile.() -> Result): List<String> {
        val out = mutableListOf<String>()
        repeat(10) {
            val v = op().vv()
            out += v
            if (v == "EOF") return out
        }
        return out
    }

    /** Runs [ops] on [file] with every dialect (or only [dialects]) and checks the sequence of records read against [expected]. */
    private fun check(
        file: String, label: String, expected: String, dialects: Set<String> = managers.keys, ops: DBFile.() -> List<String>
    ) {
        managers.filterKeys { it in dialects }.forEach { (dialect, manager) ->
            val dbFile = manager.openFile(file)
            try {
                assertEquals(expected, dbFile.ops().joinToString(" "), "$file $label ($dialect dialect)")
            } finally {
                manager.closeFile(file)
            }
        }
    }

    private fun DBFile.n(times: Int, op: DBFile.() -> Result) = (1..times).map { op().vv() }

    /**
     * `%FOUND` after SETLL/SETGT ([DBFile.setllFound], [DBFile.setgtFound]): a record at or after / after the key in the
     * key order of the file, by RRN for the physical file without keys. P17L0 has KA, KC ascending. Expected values:
     * programs FOUNDSET (steps Fnn, Ann, Unn) and FOUNDF2 (steps Snn) of smeuperp docs/ibmi-proof, run on IBM i (V7R5, 2026-12-18, jariko issue 859);
     * *LOVAL / *HIVAL of the 5S0 key are -99999 / 99999.
     */
    @Test
    fun foundAfterSetllAndSetgt() {
        // P17L0, keys all ascending, only with the default dialect: HSQLDB does not take the row-value comparison of
        // the PostgreSQL dialect ("data type cast needed for parameter"), the same as for its positioned reads
        fun found(file: String, label: String, expected: Boolean, probe: DBFile.() -> Boolean) =
            check(file, label, expected.toString(), if (file == L0) setOf("default") else managers.keys) {
                listOf(probe().toString())
            }
        found(L2, "F01 SETLL 300/5", false) { setllFound(listOf("300", "5")) }
        found(L2, "F02 SETLL 300/15", true) { setllFound(listOf("300", "15")) }
        found(L2, "F03 SETGT 300/10", false) { setgtFound(listOf("300", "10")) }
        found(L2, "F04 SETGT 300/20", true) { setgtFound(listOf("300", "20")) }
        found(L1, "F05 SETLL 100/25", false) { setllFound(listOf("100", "25")) }
        found(L1, "F06 SETLL 100/15", true) { setllFound(listOf("100", "15")) }
        found(L1, "F07 SETGT 100/20", false) { setgtFound(listOf("100", "20")) }
        found(L1, "F08 SETGT 300/20", true) { setgtFound(listOf("300", "20")) }
        found(L2, "F09 SETLL 300", true) { setllFound(listOf("300")) }
        found(L2, "F10 SETGT 300", false) { setgtFound(listOf("300")) }
        found(L2, "F11 SETGT 200", true) { setgtFound(listOf("200")) }
        found(L1, "F12 SETLL 100", true) { setllFound(listOf("100")) }
        found(L1, "F13 SETGT 100", false) { setgtFound(listOf("100")) }
        found(L1, "F14 SETGT 200", true) { setgtFound(listOf("200")) }
        found(L2, "F15 SETLL 50", true) { setllFound(listOf("50")) }
        found(L1, "F16 SETLL 999", true) { setllFound(listOf("999")) }
        found(L2, "F17 SETLL *LOVAL", true) { setllFound(listOf("-99999")) }
        found(L2, "F18 SETLL *HIVAL", false) { setllFound(listOf("99999")) }
        found(L2, "F19 SETGT *HIVAL", false) { setgtFound(listOf("99999")) }
        found(L2, "F20 SETGT *LOVAL", true) { setgtFound(listOf("-99999")) }
        found(L2, "S07 SETLL 999", false) { setllFound(listOf("999")) }
        found(L2, "S09 SETLL 250", true) { setllFound(listOf("250")) }
        found(L2, "S11 SETGT 100", true) { setgtFound(listOf("100")) }
        found(L1, "S13 SETLL 50", false) { setllFound(listOf("50")) }
        found(L0, "A01 SETLL 300/25", false) { setllFound(listOf("300", "25")) }
        found(L0, "A02 SETLL 300/15", true) { setllFound(listOf("300", "15")) }
        found(L0, "A03 SETGT 300/20", false) { setgtFound(listOf("300", "20")) }
        found(L0, "A04 SETGT 300/10", true) { setgtFound(listOf("300", "10")) }
        found(L0, "A05 SETLL 300", true) { setllFound(listOf("300")) }
        found(L0, "A06 SETGT 300", false) { setgtFound(listOf("300")) }
        found(L0, "A07 SETGT 200", true) { setgtFound(listOf("200")) }
        found(L0, "A08 SETLL 999", false) { setllFound(listOf("999")) }
        found(L0, "A09 SETLL 50", true) { setllFound(listOf("50")) }
        found(L0, "A10 SETGT 200/10", true) { setgtFound(listOf("200", "10")) }
        found(L0, "A11 SETLL 200/35", true) { setllFound(listOf("200", "35")) }
        found(PF, "U01 SETLL RRN 7", true) { setllFound(listOf("7")) }
        found(PF, "U02 SETLL RRN 8", false) { setllFound(listOf("8")) }
        found(PF, "U03 SETGT RRN 7", false) { setgtFound(listOf("7")) }
        found(PF, "U04 SETGT RRN 6", true) { setgtFound(listOf("6")) }
        found(PF, "U05 SETLL RRN 1", true) { setllFound(listOf("1")) }
        // the probe neither moves the position nor breaks a read in progress (pages of 2 rows)
        check(L2, "SETLL 200 probe READ x3", "R4 R1 R5") {
            setll("200")
            setllFound(listOf("999"))
            n(1) { read() } + setgtFound(listOf("300")).let { n(2) { read() } }
        }
    }

    @Test
    fun p17l1KaDescendingKcAscending() {
        check(L1, "T01 READ", "R3 R7 R1 R5 R4 R6 R2 EOF") { all { read() } }
        check(L1, "T02 SETGT *HIVAL READP", "EOF") { setgt("99999"); all { readPrevious() } }
        check(L1, "T04 SETLL 200/10 READ x3", "R1 R5 R4") { setll(listOf("200", "10")); n(3) { read() } }
        check(L1, "T05 SETLL 250/0 READ x2", "R1 R5") { setll(listOf("250", "0")); n(2) { read() } }
        check(L1, "T06 SETLL 200 READ x3", "R1 R5 R4") { setll("200"); n(3) { read() } }
        check(L1, "T07 SETGT 200 READ x2", "R6 R2") { setgt("200"); n(2) { read() } }
        check(L1, "T08 SETGT 200/10 READ x2", "R4 R6") { setgt(listOf("200", "10")); n(2) { read() } }
        check(L1, "T09 SETLL 200 READP x2", "R7 R3") { setll("200"); n(2) { readPrevious() } }
        check(L1, "T10 SETGT 200 READPE 200", "R4 R5 R1 EOF") { setgt("200"); all { readPreviousEqual("200") } }
        check(L1, "T11 SETLL 200 READE 200", "R1 R5 R4 EOF") { setll("200"); all { readEqual("200") } }
        check(L1, "T12 CHAIN 250, 200/30, 200/10", "EOF R4 R1") {
            listOf(chain("250"), chain(listOf("200", "30")), chain(listOf("200", "10"))).map { it.vv() }
        }
        // a CHAIN on a partial key returns the first record in key order only where the CHAIN is capped and ordered
        // (SQLDialect.capsChainToOneRow: PostgreSQL); the default dialect leaves it unordered, with ascending keys too
        check(L1, "T12 CHAIN 200", "R1", setOf("postgresql")) { listOf(chain("200").vv()) }
        check(L1, "T13 SETLL 250 | 999 | 50 READ", "R1 R3 EOF") {
            listOf("250", "999", "50").map { setll(it); read().vv() }
        }
        check(L1, "T14 SETLL 250 READP", "R7") { setll("250"); n(1) { readPrevious() } }
        check(L1, "T15 SETGT 200/30 READP x2", "R4 R5") { setgt(listOf("200", "30")); n(2) { readPrevious() } }
        check(L1, "T16 SETLL 200/20 READ x2", "R4 R6") { setll(listOf("200", "20")); n(2) { read() } }
        check(L1, "T17 CHAIN 200 READ x2", "R1 R5 R4", setOf("postgresql")) { listOf(chain("200").vv()) + n(2) { read() } }
        check(L1, "T18 SETLL 200/10 READE 200/10", "R1 R5 EOF") {
            setll(listOf("200", "10")); all { readEqual(listOf("200", "10")) }
        }
        check(L1, "T19 SETGT 250 READ x2", "R1 R5") { setgt("250"); n(2) { read() } }
        check(L1, "T20 SETLL 300/15 READ", "R7") { setll(listOf("300", "15")); n(1) { read() } }
    }

    @Test
    fun p17l2KaAscendingKcDescending() {
        check(L2, "T01 READ", "R2 R6 R4 R1 R5 R7 R3 EOF") { all { read() } }
        check(L2, "T02 SETGT *HIVAL READP", "R3 R7 R5 R1 R4 R6 R2 EOF") { setgt("99999"); all { readPrevious() } }
        check(L2, "T04 SETLL 200/10 READ x3", "R1 R5 R7") { setll(listOf("200", "10")); n(3) { read() } }
        check(L2, "T05 SETLL 250/0 READ x2", "R7 R3") { setll(listOf("250", "0")); n(2) { read() } }
        check(L2, "T06 SETLL 200 READ x3", "R4 R1 R5") { setll("200"); n(3) { read() } }
        check(L2, "T07 SETGT 200 READ x2", "R7 R3") { setgt("200"); n(2) { read() } }
        check(L2, "T08 SETGT 200/10 READ x2", "R7 R3") { setgt(listOf("200", "10")); n(2) { read() } }
        check(L2, "T09 SETLL 200 READP x2", "R6 R2") { setll("200"); n(2) { readPrevious() } }
        check(L2, "T10 SETGT 200 READPE 200", "R5 R1 R4 EOF") { setgt("200"); all { readPreviousEqual("200") } }
        check(L2, "T11 SETLL 200 READE 200", "R4 R1 R5 EOF") { setll("200"); all { readEqual("200") } }
        check(L2, "T12 CHAIN 250, 200/30, 200/10", "EOF R4 R1") {
            listOf(chain("250"), chain(listOf("200", "30")), chain(listOf("200", "10"))).map { it.vv() }
        }
        // a CHAIN on a partial key returns the first record in key order only where the CHAIN is capped and ordered
        // (SQLDialect.capsChainToOneRow: PostgreSQL); the default dialect leaves it unordered, with ascending keys too
        check(L2, "T12 CHAIN 200", "R4", setOf("postgresql")) { listOf(chain("200").vv()) }
        check(L2, "T13 SETLL 250 | 999 | 50 READ", "R7 EOF R2") {
            listOf("250", "999", "50").map { setll(it); read().vv() }
        }
        check(L2, "T14 SETLL 250 READP", "R5") { setll("250"); n(1) { readPrevious() } }
        check(L2, "T15 SETGT 200/30 READP x2", "R4 R6") { setgt(listOf("200", "30")); n(2) { readPrevious() } }
        check(L2, "T16 SETLL 200/20 READ x2", "R1 R5") { setll(listOf("200", "20")); n(2) { read() } }
        check(L2, "T17 CHAIN 200 READ x2", "R4 R1 R5", setOf("postgresql")) { listOf(chain("200").vv()) + n(2) { read() } }
        check(L2, "T18 SETLL 200/10 READE 200/10", "R1 R5 EOF") {
            setll(listOf("200", "10")); all { readEqual(listOf("200", "10")) }
        }
        check(L2, "T19 SETGT 250 READ x2", "R7 R3") { setgt("250"); n(2) { read() } }
        check(L2, "T20 SETLL 300/15 READ", "R3") { setll(listOf("300", "15")); n(1) { read() } }
    }
}
