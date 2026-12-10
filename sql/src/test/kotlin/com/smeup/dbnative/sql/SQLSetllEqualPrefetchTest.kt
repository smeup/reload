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

import com.smeup.dbnative.file.Record
import com.smeup.dbnative.model.Field
import com.smeup.dbnative.model.FileMetadata
import com.smeup.dbnative.sql.utils.*
import org.junit.AfterClass
import org.junit.BeforeClass
import org.junit.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * SETLL with EQ indicator ([com.smeup.dbnative.file.DBFile.equal]) on a keyed table with `__RNN`: the indicator comes
 * from the first row of the positioning query, which the read that follows reuses. Table EMPLOYEE keyed on WORKDEPT,
 * whose rows have duplicate keys (C01 has four), so the small first pages of the adaptive paging end in the middle of
 * the duplicates.
 */
class SQLSetllEqualPrefetchTest {

    companion object {
        private lateinit var dbManager: SQLDBMManager
        private const val FILE = "EMPLOYEE_BY_DEPT"

        @BeforeClass
        @JvmStatic
        fun setUp() {
            dbManager = dbManagerForTest()
            createAndPopulateEmployeeTable(dbManager)
            val fields = listOf(Field("EMPNO"), Field("FIRSTNME"), Field("MIDINIT"), Field("LASTNAME"), Field("WORKDEPT"))
            dbManager.registerMetadata(FileMetadata(FILE, EMPLOYEE_TABLE_NAME, fields, listOf("WORKDEPT")), true)
        }

        @AfterClass
        @JvmStatic
        fun tearDown() {
            dbManager.close()
            destroyDatabase()
        }
    }

    private fun name(r: Record) = "${r["FIRSTNME"]?.trim()} ${r["LASTNAME"]?.trim()}"

    private fun deptRows(dept: String): List<String> {
        val dbFile = dbManager.openFile(FILE)
        dbFile.setll(dept)
        val rows = mutableListOf<String>()
        while (true) {
            val r = dbFile.readEqual(dept)
            if (r.record.isEmpty()) break
            rows += name(r.record)
        }
        dbManager.closeFile(FILE)
        return rows
    }

    @Test
    fun equalThenReadEqualReturnsAllTheDuplicatesInArrivalOrderAcrossPages() {
        val expected = deptRows("C01") // SETLL + READE only, no equal(): the reference
        assertEquals(4, expected.size)

        val dbFile = dbManager.openFile(FILE)
        dbFile.setll("C01")
        assertTrue(dbFile.equal())
        val rows = mutableListOf<String>()
        while (true) {
            val r = dbFile.readEqual("C01")
            if (r.record.isEmpty()) break
            rows += name(r.record)
        }
        assertEquals(expected, rows)
        dbManager.closeFile(FILE)
    }

    @Test
    fun equalIsFalseForAMissingKeyAndReadEqualThenEnds() {
        val dbFile = dbManager.openFile(FILE)
        dbFile.setll("XXX")
        assertFalse(dbFile.equal())
        assertTrue(dbFile.readEqual("XXX").record.isEmpty())
        dbManager.closeFile(FILE)
    }

    @Test
    fun equalIsFalseWhenTheNextKeyIsGreater() {
        val dbFile = dbManager.openFile(FILE)
        dbFile.setll("C00") // before C01: positioned on the first C01 row, which is not equal
        assertFalse(dbFile.equal())
        assertEquals("SALLY KWAN", name(dbFile.read().record)) // READ gets that row
        dbManager.closeFile(FILE)
    }

    @Test
    fun equalThenReadWalksTheFileFromThePosition() {
        val reference = dbManager.openFile(FILE).let { f ->
            f.setll("C01")
            List(6) { name(f.read().record) }.also { dbManager.closeFile(FILE) }
        }
        val dbFile = dbManager.openFile(FILE)
        dbFile.setll("C01")
        assertTrue(dbFile.equal())
        assertEquals(reference, List(6) { name(dbFile.read().record) })
        dbManager.closeFile(FILE)
    }

    @Test
    fun aSecondSetllWithEqualStartsOver() {
        val dbFile = dbManager.openFile(FILE)
        dbFile.setll("C01")
        assertTrue(dbFile.equal())
        dbFile.setll("A00")
        assertTrue(dbFile.equal())
        assertEquals("CHRISTINE HAAS", name(dbFile.readEqual("A00").record))
        dbManager.closeFile(FILE)
    }

    @Test
    fun aBackwardReadAfterEqualIsNotServedFromTheForwardPage() {
        val dbFile = dbManager.openFile(FILE)
        dbFile.setll("C01")
        assertTrue(dbFile.equal())
        // READP after SETLL: the record before the first C01 row, whatever equal() fetched
        val reference = dbManager.openFile(FILE).let { f ->
            f.setll("C01")
            name(f.readPrevious().record).also { dbManager.closeFile(FILE) }
        }
        val dbFile2 = dbManager.openFile(FILE)
        dbFile2.setll("C01")
        assertTrue(dbFile2.equal())
        assertEquals(reference, name(dbFile2.readPrevious().record))
        dbManager.closeFile(FILE)
    }

    @Test
    fun readEqualWithAnotherKeyThanSetllEndsLikeBefore() {
        val dbFile = dbManager.openFile(FILE)
        dbFile.setll("C01")
        assertTrue(dbFile.equal())
        val r = dbFile.readEqual("A00")
        assertTrue(r.record.isEmpty())
        assertTrue(dbFile.eof())
        dbManager.closeFile(FILE)
    }
}
