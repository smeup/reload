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

/**
 * A positioning-based read is paged ([SQLDialect.pageSize] rows per query) and resumed transparently. When a page ends
 * in the middle of the rows that share a key, the resume must go on with the rows of that key that are still to be
 * read, not skip to the next key. Table EMPLOYEE keyed on WORKDEPT: department C01 has four rows.
 */
class SQLPageResumeDuplicatesTest {

    companion object {
        private const val FILE = "EMPLOYEE_BY_DEPT"
        private lateinit var dbManager: SQLDBMManager

        @BeforeClass
        @JvmStatic
        fun setUp() {
            val base = dbManagerForTest()
            createAndPopulateEmployeeTable(base)
            // same database, small pages so that the four C01 rows span several pages
            dbManager = object : SQLDBMManager(base.connectionConfig) {
                override val dialect: SQLDialect = DefaultSQLDialect(pageSize = 3)
            }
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

    @Test
    fun readEqualReturnsAllTheRowsOfAKeyThatSpansPages() {
        val dbFile = dbManager.openFile(FILE)
        dbFile.setll("C01")
        val rows = mutableListOf<String>()
        while (true) {
            val r = dbFile.readEqual("C01")
            if (r.record.isEmpty()) break
            rows += name(r.record)
        }
        dbManager.closeFile(FILE)
        assertEquals(4, rows.size, "rows read: $rows")
    }

    private fun readAll(manager: SQLDBMManager): List<String> {
        val dbFile = manager.openFile(FILE)
        dbFile.setll("A")
        val rows = mutableListOf<String>()
        while (true) {
            val r = dbFile.read()
            if (r.record.isEmpty()) break
            rows += name(r.record)
        }
        manager.closeFile(FILE)
        return rows
    }

    @Test
    fun readWalksTheWholeFileAcrossPagesWithoutSkippingDuplicates() {
        // reference: the same walk with pages large enough to hold the whole table
        val wide = object : SQLDBMManager(dbManager.connectionConfig) {
            override val dialect: SQLDialect = DefaultSQLDialect(pageSize = 1000)
        }
        val fields = listOf(Field("EMPNO"), Field("FIRSTNME"), Field("MIDINIT"), Field("LASTNAME"), Field("WORKDEPT"))
        wide.registerMetadata(FileMetadata(FILE, EMPLOYEE_TABLE_NAME, fields, listOf("WORKDEPT")), true)
        assertEquals(readAll(wide), readAll(dbManager))
    }
}
