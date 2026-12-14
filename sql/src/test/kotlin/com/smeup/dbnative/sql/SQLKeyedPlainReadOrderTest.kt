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

import com.smeup.dbnative.model.Field
import com.smeup.dbnative.model.FileMetadata
import com.smeup.dbnative.sql.utils.*
import org.junit.AfterClass
import org.junit.BeforeClass
import org.junit.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals

/**
 * A READ with no positioning before it walks a keyed file in key order, as on IBM i, and the records with the same key
 * in arrival order (RRN). Two logicals of the same table with different keys return the records in two different
 * orders. Table EMPLOYEE: its rows are not stored in WORKDEPT nor in LASTNAME order.
 */
class SQLKeyedPlainReadOrderTest {

    companion object {
        private const val ARRIVAL = "EMPLOYEE_ARRIVAL"
        private const val BY_DEPT = "EMPLOYEE_BY_DEPT"
        private const val BY_LASTNAME = "EMPLOYEE_BY_LASTNAME"
        private lateinit var dbManager: SQLDBMManager
        /** same database, pages of 3 rows: the read goes on across many pages and through the duplicates of a key */
        private lateinit var smallPages: SQLDBMManager

        @BeforeClass
        @JvmStatic
        fun setUp() {
            dbManager = dbManagerForTest()
            createAndPopulateEmployeeTable(dbManager)
            val fields = listOf(Field("EMPNO"), Field("FIRSTNME"), Field("MIDINIT"), Field("LASTNAME"), Field("WORKDEPT"))
            dbManager.registerMetadata(FileMetadata(ARRIVAL, EMPLOYEE_TABLE_NAME, fields, emptyList()), true)
            dbManager.registerMetadata(FileMetadata(BY_DEPT, EMPLOYEE_TABLE_NAME, fields, listOf("WORKDEPT")), true)
            dbManager.registerMetadata(FileMetadata(BY_LASTNAME, EMPLOYEE_TABLE_NAME, fields, listOf("LASTNAME")), true)
            smallPages = object : SQLDBMManager(dbManager.connectionConfig) {
                override val dialect: SQLDialect = DefaultSQLDialect(pageSize = 3)
            }
            smallPages.registerMetadata(FileMetadata(BY_DEPT, EMPLOYEE_TABLE_NAME, fields, listOf("WORKDEPT")), true)
        }

        @AfterClass
        @JvmStatic
        fun tearDown() {
            smallPages.close()
            dbManager.close()
            destroyDatabase()
        }
    }

    /** (EMPNO, WORKDEPT, LASTNAME) of every record, by plain READ from the start of [file]. */
    private fun readAll(file: String, manager: SQLDBMManager = dbManager): List<Triple<String, String, String>> {
        val dbFile = manager.openFile(file)
        val rows = mutableListOf<Triple<String, String, String>>()
        while (true) {
            val r = dbFile.read()
            if (r.record.isEmpty()) break
            rows += Triple(r.record["EMPNO"]!!.trim(), r.record["WORKDEPT"]!!.trim(), r.record["LASTNAME"]!!.trim())
        }
        manager.closeFile(file)
        return rows
    }

    @Test
    fun plainReadOfAKeyedFileIsInKeyOrderThenArrivalOrder() {
        val arrival = readAll(ARRIVAL)
        val expected = arrival.sortedBy { it.second } // stable: same WORKDEPT stays in arrival order
        assertNotEquals(arrival, expected, "the test needs a table not stored in key order")
        assertEquals(expected, readAll(BY_DEPT))
    }

    @Test
    fun twoLogicalsOfTheSameTableAreReadEachInItsOwnKeyOrder() {
        val arrival = readAll(ARRIVAL)
        assertEquals(arrival.sortedBy { it.third }, readAll(BY_LASTNAME))
        assertNotEquals(readAll(BY_DEPT), readAll(BY_LASTNAME))
    }

    @Test
    fun plainReadOfAKeyedFileGoesOnAcrossPagesWithoutLosingDuplicates() {
        val expected = readAll(ARRIVAL).sortedBy { it.second }
        assertEquals(expected, readAll(BY_DEPT, smallPages))
    }
}
