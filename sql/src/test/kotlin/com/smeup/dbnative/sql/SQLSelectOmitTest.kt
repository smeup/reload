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
import com.smeup.dbnative.sql.utils.dbManagerForTest
import com.smeup.dbnative.sql.utils.destroyDatabase
import org.junit.AfterClass
import org.junit.Assume
import org.junit.BeforeClass
import org.junit.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import java.sql.SQLException

/**
 * Logical files with select/omit rules ([FileMetadata.implicitWhere]: the DDS rules as an SQL condition on the physical
 * table). Expected values are the output of the same operations run on IBM i (V7R5, srvlab01, 2026-12-16) on the
 * physical file P19FILE (KD 3A, KA 5S0, VB 1A, VC 8S0, VV 3A) and its logicals, all FIFO, keyed KD, KA, DYNSLT No:
 * P19L4 with the rules of MUDB044L (omits, a select, the implicit final omit), P19L5 of MUDB045L (select VALUES),
 * P19L6 of MUDB046L (select RANGE), P19L2 of MUDB024L (omits only, the implicit final select); P19L0 has no rules.
 * Programs RPGPROOF19-22 in smeuperp docs/ibmi-proof. Rows in arrival order, KD/KA/VB/VC/VV: see [DATA].
 * Each check lists the VV of the records read, EOF for end of file or record not found.
 *
 * Every check runs with pages of 2 rows and with the default and the PostgreSQL dialects, except a CHAIN on a partial
 * key, which returns the first record in key order only where the CHAIN is ordered (PostgreSQL).
 */
class SQLSelectOmitTest {

    companion object {
        private const val TABLE = "P19FILE"
        private val DATA = listOf(
            listOf("K1", "1001", "A", "20260101", "R1"), listOf("K1", "1000", "A", "20260101", "R2"),
            listOf("K2", "2000", "Z", "20250630", "R3"), listOf("K2", "2001", "B", "20250629", "R4"),
            listOf("K3", "3000", "C", "20260601", "R5"), listOf("K3", "3001", "D", "20260602", "R6"),
            listOf("K4", "4000", "E", "20261231", "R7"), listOf("K4", "4001", "A", "20270101", "R8"),
            listOf("K1", "1001", "Z", "20261231", "R9"), listOf("K5", "5000", "X", "20250101", "R10")
        )
        private val RULES = mapOf(
            "P19L0" to "",
            "P19L4" to "NOT(\"KA\" <= 1000) AND NOT(\"VC\" < 20250630) AND NOT(\"VC\" > 20260601) AND \"VB\" IN ('A', 'B', 'C', 'D')",
            "P19L5" to "\"VB\" IN ('A', 'Z')",
            "P19L6" to "\"VC\" >= 20260101 AND \"VC\" <= 20261231",
            "P19L2" to "NOT(\"VB\" = 'A') AND NOT(\"VB\" = 'Z')"
        )
        private lateinit var base: SQLDBMManager
        private lateinit var managers: Map<String, SQLDBMManager>

        @BeforeClass
        @JvmStatic
        fun setUp() {
            base = dbManagerForTest()
            base.connection.createStatement().use {
                it.execute(
                    "CREATE TABLE \"$TABLE\" (\"__RNN\" BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1) PRIMARY KEY, " +
                        "\"KD\" CHAR(3), \"KA\" DECIMAL(5, 0), \"VB\" CHAR(1), \"VC\" DECIMAL(8, 0), \"VV\" CHAR(3))"
                )
            }
            managers = mapOf(
                "default" to object : SQLDBMManager(base.connectionConfig) {
                    override val dialect: SQLDialect = DefaultSQLDialect(pageSize = 2)
                },
                // HSQLDB cannot prepare the row-value comparisons of PostgreSQL (`(k1, k2) >= (?, ?)`, untyped
                // parameters): there positioning and page resume use the per-key conditions of the default dialect,
                // the rest is PostgreSQL's (CHAIN capped to one row in key order). On PostgreSQL (CI integration test)
                // the dialect is the real one
                "postgresql" to object : SQLDBMManager(base.connectionConfig) {
                    override val dialect: SQLDialect = PostgreSQLDialect(pageSize = 2).let { pg ->
                        if (!base.connection.metaData.databaseProductName.contains("HSQL", ignoreCase = true)) pg
                        else object : SQLDialect by pg {
                            private val portable = DefaultSQLDialect(pageSize = 2)
                            override fun continuesByRowValue(): Boolean = false
                            override fun buildPositioningConditions(
                                fileKeys: List<String>,
                                positioningKeys: List<String>,
                                method: PositioningMethod,
                                forward: Boolean,
                                buildReplacements: (List<String>) -> List<String>
                            ) = portable.buildPositioningConditions(fileKeys, positioningKeys, method, forward, buildReplacements)
                        }
                    }
                }
            )
            val fields = listOf(Field("KD"), Field("KA", numeric = true), Field("VB"), Field("VC", numeric = true), Field("VV"))
            managers.values.forEach { manager ->
                RULES.forEach { (file, rules) ->
                    manager.registerMetadata(FileMetadata(file, TABLE, fields, listOf("KD", "KA"), implicitWhere = rules), true)
                }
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

    /** The rows of [DATA] only, in arrival order (the RRN goes on growing: arrival order is kept). */
    private fun load() {
        base.connection.createStatement().use { it.executeUpdate("DELETE FROM \"$TABLE\"") }
        DATA.forEach { row ->
            base.connection.prepareStatement(
                "INSERT INTO \"$TABLE\" (\"KD\", \"KA\", \"VB\", \"VC\", \"VV\") VALUES (?, ?, ?, ?, ?)"
            ).use { ps ->
                row.forEachIndexed { i, v -> ps.setString(i + 1, v) }
                ps.executeUpdate()
            }
        }
    }

    private fun Result.vv(): String = if (record.isEmpty()) "EOF" else record["VV"]!!.trim()

    private fun DBFile.all(op: DBFile.() -> Result): List<String> {
        val out = mutableListOf<String>()
        repeat(12) {
            val v = op().vv()
            out += v
            if (v == "EOF") return out
        }
        return out
    }

    private fun DBFile.n(times: Int, op: DBFile.() -> Result) = (1..times).map { op().vv() }

    /** The whole file again from the start, as RPGPROOF19-22 print after `|`. */
    private fun DBFile.reread(): List<String> = listOf("|") + run { setll(""); all { read() } }

    /**
     * Runs [ops] on [file] with every dialect (or only [dialects]), on freshly loaded rows, and checks the sequence of
     * records read against [expected]. [ops] gets the logical file and P19L0 (no rules), open at the same time.
     */
    private fun check(
        file: String, label: String, expected: String, dialects: Set<String> = managers.keys,
        ops: DBFile.(DBFile) -> List<String>
    ) {
        managers.filterKeys { it in dialects }.forEach { (dialect, manager) ->
            load()
            val dbFile = manager.openFile(file)
            val all = manager.openFile("P19L0")
            try {
                assertEquals(expected, dbFile.ops(all).joinToString(" "), "$file $label ($dialect dialect)")
            } finally {
                manager.closeFile(file)
                manager.closeFile("P19L0")
            }
        }
    }

    private fun record(kd: String, ka: String, vb: String, vc: String, vv: String) =
        Record(RecordField("KD", kd), RecordField("KA", ka), RecordField("VB", vb), RecordField("VC", vc), RecordField("VV", vv))

    /** The reads of T01-T09, the same on every logical. */
    private fun reads(file: String, expected: List<String>) {
        check(file, "T01 READ", expected[0]) { all { read() } }
        check(file, "T02 SETGT *HIVAL READP", expected[1]) { setgt("ZZZ"); all { readPrevious() } }
        check(file, "T03 CHAIN K1 K2 K3 K4 K5", expected[2], setOf("postgresql")) {
            listOf("K1", "K2", "K3", "K4", "K5").map { chain(it).vv() }
        }
        check(file, "T04 CHAIN K1/1000 K1/1001 K5/5000", expected[3]) {
            listOf(listOf("K1", "1000"), listOf("K1", "1001"), listOf("K5", "5000")).map { chain(it).vv() }
        }
        check(file, "T05 SETLL K2 READ x2", expected[4]) { setll("K2"); n(2) { read() } }
        check(file, "T06 SETGT K1 READ, SETGT K3 READP", expected[5]) {
            setgt("K1"); n(1) { read() } + run { setgt("K3"); n(1) { readPrevious() } }
        }
        check(file, "T07 SETLL K1 READE K1", expected[6]) { setll("K1"); all { readEqual("K1") } }
        check(file, "T08 SETGT K1 READPE K1", expected[7]) { setgt("K1"); all { readPreviousEqual("K1") } }
        check(file, "T09 SETLL K5, K1/1000, K1, K2/2001 %EQUAL", expected[8]) {
            listOf(listOf("K5"), listOf("K1", "1000"), listOf("K1"), listOf("K2", "2001")).map {
                setll(it); if (equal()) "1" else "0"
            }
        }
    }

    /** T10: WRITE through the logical of a record it omits: stored in the physical file, not visible through the logical. */
    private fun writeOmitted(file: String, vb: String) =
        check(file, "T10 WRITE omitted K6", "EOF R11") { all ->
            write(record("K6", "6000", vb, "20250101", "R11"))
            listOf(chain("K6").vv(), all.chain("K6").vv())
        }

    /** T11: UPDATE through the logical of the record just read, so that the logical omits it; the READ loop goes on. */
    private fun updateOut(file: String, expected: String, changes: Map<String, String>) =
        check(file, "T11 READ UPDATE out READ", expected) {
            val first = read()
            changes.forEach { (k, v) -> first.record[k] = v }
            update(first.record)
            listOf(first.vv(), "upd") + all { read() } + reread()
        }

    /**
     * T12: after the first READ, another file (P19L0 on IBM i; here a plain SQL UPDATE, as another program would do)
     * changes a record ahead so that the logical selects it: the READ loop reads it when it gets there.
     */
    private fun updateInto(file: String, expected: String, key: List<String>, changes: Map<String, String>) =
        check(file, "T12 READ, other file UPDATE into, READ", expected) {
            val first = read().vv()
            base.connection.prepareStatement(
                "UPDATE \"$TABLE\" SET " + changes.keys.joinToString(", ") { "\"$it\" = ?" } + " WHERE \"KD\" = ? AND \"KA\" = ?"
            ).use { ps ->
                (changes.values + key).forEachIndexed { i, v -> ps.setString(i + 1, v) }
                ps.executeUpdate()
            }
            listOf(first, "upd") + all { read() } + reread()
        }

    /** T13: CHAIN K1 then DELETE through the logical. */
    private fun deleteK1(file: String, expected: String) =
        check(file, "T13 CHAIN K1 DELETE", expected, setOf("postgresql")) {
            val found = chain("K1")
            delete(found.record)
            listOf(found.vv(), "del") + reread()
        }

    @Test
    fun rulesOfMudb044lOmitsSelectAndImplicitOmit() {
        reads(
            "P19L4", listOf(
                "R1 R5 EOF", "R5 R1 EOF", "R1 EOF R5 EOF EOF", "EOF R1 EOF", "R5 EOF", "R5 R5", "R1 EOF", "R1 EOF",
                "0 0 1 0"
            )
        )
        writeOmitted("P19L4", "X")
        updateOut("P19L4", "R1 upd R5 EOF | R5 EOF", mapOf("VB" to "X", "VC" to "20250101"))
        updateInto("P19L4", "R1 upd R5 R10 EOF | R1 R5 R10 EOF", listOf("K5", "5000"), mapOf("VB" to "A", "VC" to "20260101"))
        deleteK1("P19L4", "R1 del | R5 EOF")
    }

    @Test
    fun rulesOfMudb045lSelectValues() {
        reads(
            "P19L5", listOf(
                "R2 R1 R9 R3 R8 EOF", "R8 R3 R9 R1 R2 EOF", "R2 R3 EOF R8 EOF", "R2 R1 EOF", "R3 R8", "R3 R3",
                "R2 R1 R9 EOF", "R9 R1 R2 EOF", "0 1 1 0"
            )
        )
        writeOmitted("P19L5", "X")
        updateOut("P19L5", "R2 upd R1 R9 R3 R8 EOF | R1 R9 R3 R8 EOF", mapOf("VB" to "X", "VC" to "20250101"))
        updateInto(
            "P19L5", "R2 upd R1 R9 R3 R8 R10 EOF | R2 R1 R9 R3 R8 R10 EOF", listOf("K5", "5000"),
            mapOf("VB" to "A", "VC" to "20260101")
        )
        deleteK1("P19L5", "R2 del | R1 R9 R3 R8 EOF")
    }

    @Test
    fun rulesOfMudb046lSelectRange() {
        reads(
            "P19L6", listOf(
                "R2 R1 R9 R5 R6 R7 EOF", "R7 R6 R5 R9 R1 R2 EOF", "R2 EOF R5 R7 EOF", "R2 R1 EOF", "R5 R6", "R5 R6",
                "R2 R1 R9 EOF", "R9 R1 R2 EOF", "0 1 1 0"
            )
        )
        writeOmitted("P19L6", "X")
        updateOut("P19L6", "R2 upd R1 R9 R5 R6 R7 EOF | R1 R9 R5 R6 R7 EOF", mapOf("VB" to "X", "VC" to "20250101"))
        updateInto(
            "P19L6", "R2 upd R1 R9 R5 R6 R7 R10 EOF | R2 R1 R9 R5 R6 R7 R10 EOF", listOf("K5", "5000"),
            mapOf("VB" to "A", "VC" to "20260101")
        )
        deleteK1("P19L6", "R2 del | R1 R9 R5 R6 R7 EOF")
    }

    @Test
    fun rulesOfMudb024lOmitsOnlyAndImplicitSelect() {
        reads(
            "P19L2", listOf(
                "R4 R5 R6 R7 R10 EOF", "R10 R7 R6 R5 R4 EOF", "EOF R4 R5 R7 R10", "EOF EOF R10", "R4 R5", "R4 R6",
                "EOF", "EOF", "1 0 0 1"
            )
        )
        writeOmitted("P19L2", "A")
        updateOut("P19L2", "R4 upd R5 R6 R7 R10 EOF | R5 R6 R7 R10 EOF", mapOf("VB" to "A"))
        updateInto("P19L2", "R4 upd R5 R6 R7 R8 R10 EOF | R4 R5 R6 R7 R8 R10 EOF", listOf("K4", "4001"), mapOf("VB" to "B"))
    }

    /**
     * A logical with select/omit on a table without `__RNN`: an UPDATE cannot go by RRN, it goes through the cursor,
     * which HSQLDB refuses when the WHERE of the rules reads the changed column. The error says why, instead of the
     * bare engine message. HSQLDB only: on PostgreSQL pgjdbc updates by primary key.
     */
    @Test
    fun updateOfAFileWithRulesAndNoRrnColumnFailsWithAClearMessage() {
        Assume.assumeTrue(base.connection.metaData.databaseProductName.contains("HSQL", ignoreCase = true))
        val table = "P19NORRN"
        base.connection.createStatement().use {
            it.execute("CREATE TABLE \"$table\" (\"KD\" CHAR(3), \"KA\" DECIMAL(5, 0), \"VB\" CHAR(1), \"VV\" CHAR(3), PRIMARY KEY (\"KD\", \"KA\"))")
            it.executeUpdate("INSERT INTO \"$table\" VALUES ('K1', 1000, 'A', 'R2')")
        }
        val manager = SQLDBMManager(base.connectionConfig)
        try {
            val fields = listOf(Field("KD"), Field("KA", numeric = true), Field("VB"), Field("VV"))
            manager.registerMetadata(FileMetadata("P19NRL5", table, fields, listOf("KD", "KA"), implicitWhere = "\"VB\" IN ('A', 'Z')"), true)
            val file = manager.openFile("P19NRL5")
            val first = file.read()
            assertEquals("R2", first.vv())
            first.record["VB"] = "Z"
            val e = assertFailsWith<SQLException> { file.update(first.record) }
            assertTrue(e.message!!.contains("select/omit") && e.message!!.contains("__RNN"), e.message)
        } finally {
            manager.close()
            base.connection.createStatement().use { it.execute("DROP TABLE \"$table\"") }
        }
    }
}
