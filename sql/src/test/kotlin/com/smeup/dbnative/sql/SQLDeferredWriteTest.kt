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
import com.smeup.dbnative.file.RecordField
import com.smeup.dbnative.model.CharacterType
import com.smeup.dbnative.sql.utils.createFile
import com.smeup.dbnative.sql.utils.dbManagerForTest
import com.smeup.dbnative.utils.TypedMetadata
import com.smeup.dbnative.utils.fieldByType
import org.junit.After
import org.junit.Before
import org.junit.Test
import kotlin.test.assertEquals

/** [com.smeup.dbnative.file.DBFile.write] with `deferrable = true`: records are sent late but never observed late. */
class SQLDeferredWriteTest {

    private val table = "DEFERRED_W"
    private lateinit var dbManager: SQLDBMManager

    private fun rec(a: String, b: String) = Record(RecordField("A", a), RecordField("B", b))

    /** Rows really in the table, counted outside reload's file API. */
    private fun rowsInTable(): Int =
        dbManager.connection.createStatement().use { st ->
            st.executeQuery("SELECT COUNT(*) FROM \"$table\"").use { it.next(); it.getInt(1) }
        }

    @Before
    fun setUp() {
        dbManager = dbManagerForTest()
        createFile(
            TypedMetadata(table, table, listOf("A" fieldByType CharacterType(10), "B" fieldByType CharacterType(10)), listOf("A")),
            dbManager
        )
    }

    @After
    fun tearDown() {
        dbManager.connection.createStatement().use { it.execute("DROP TABLE \"$table\"") }
        dbManager.close()
    }

    @Test
    fun deferredWritesAreNotSentUntilNeeded() {
        val file = dbManager.openFile(table)
        (1..3).forEach { file.write(rec("K$it", "v"), deferrable = true) }
        assertEquals(0, rowsInTable())
        file.close()
        assertEquals(3, rowsInTable())
    }

    @Test
    fun aReadSeesDeferredWrites() {
        val file = dbManager.openFile(table)
        file.write(rec("ONE", "x"), deferrable = true)
        assertEquals(0, rowsInTable())
        assertEquals("x", file.chain("ONE").record["B"]?.trim())
        assertEquals(1, rowsInTable())
    }

    @Test
    fun anAccessToAnotherFileSendsThemToo() {
        val file = dbManager.openFile(table)
        file.write(rec("ONE", "x"), deferrable = true)
        val other = dbManager.openFile(table)
        other.setll("ONE")
        assertEquals(1, rowsInTable())
    }

    @Test
    fun aPlainWriteKeepsTheOrder() {
        val file = dbManager.openFile(table)
        file.write(rec("ONE", "x"), deferrable = true)
        file.write(rec("TWO", "y"))
        assertEquals(2, rowsInTable())
    }

    @Test
    fun deleteAfterDeferredWriteFindsTheRecord() {
        val file = dbManager.openFile(table)
        file.write(rec("ONE", "x"), deferrable = true)
        file.chain("ONE")
        file.delete(rec("ONE", "x"))
        assertEquals(0, rowsInTable())
    }

    @Test
    fun closingTheFileSendsThem() {
        val file = dbManager.openFile(table)
        file.write(rec("ONE", "x"), deferrable = true)
        file.close()
        assertEquals(1, rowsInTable())
    }

    @Test
    fun theBatchIsSentWhenFull() {
        val file = dbManager.openFile(table)
        (1..PendingWrites.DEFAULT_BATCH_SIZE).forEach { file.write(rec("K$it", "v"), deferrable = true) }
        assertEquals(PendingWrites.DEFAULT_BATCH_SIZE, rowsInTable())
    }

    @Test
    fun notDeferrableIsExactlyAPlainWrite() {
        val file = dbManager.openFile(table)
        file.write(rec("ONE", "x"), deferrable = false)
        assertEquals(1, rowsInTable())
    }
}
