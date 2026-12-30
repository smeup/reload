/*
 *  Copyright 2026 The Reload project Authors
 *
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *       https://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 */
package com.smeup.dbnative.sql

import com.smeup.dbnative.ConnectionConfig
import com.smeup.dbnative.file.Record
import com.smeup.dbnative.file.RecordField
import com.smeup.dbnative.model.CharacterType
import com.smeup.dbnative.sql.utils.TestSQLDBType
import com.smeup.dbnative.sql.utils.createFile
import com.smeup.dbnative.sql.utils.dbManagerForTest
import com.smeup.dbnative.sql.utils.destroyDatabase
import com.smeup.dbnative.utils.TypedMetadata
import com.smeup.dbnative.utils.fieldByType
import org.junit.Assume
import org.junit.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * x'00' in a character field or key. On IBM i it is stored as it is, and it is a key different from the blank
 * (program `docs/ibmi-proof/RPGPROOF26` of smeuperp, V7R5): the packed numbers a program keeps in a text field are
 * full of it. PostgreSQL cannot store it in a text: there it becomes a blank, in keys and in records.
 */
class SQLNulCharacterTest {

    private val packed = "\u0000\u0000\u0001\u0002\u0003\u0004\u0005\u0000\u000F"
    private val low = "\u0000\u0000\u0000"

    private fun withFile(
        dbType: TestSQLDBType,
        table: String,
        manager: SQLDBMManager = dbManagerForTest(dbType),
        test: (SQLDBFile) -> Unit
    ) {
        manager.use {
            try {
                val fields = listOf("K" fieldByType CharacterType(3), "T" fieldByType CharacterType(20))
                createFile(TypedMetadata(table, table, fields, listOf("K")), manager)
                test(manager.openFile(table))
            } finally {
                destroyDatabase(dbType)
            }
        }
    }

    private fun record(key: String, text: String) = Record(RecordField("K", key), RecordField("T", text))

    private fun SQLDBFile.textOf(key: String) = chain(key).record["T"]?.trimEnd(' ')

    @Test
    fun nulIsKeptInRecords() = withFile(TestSQLDBType.HSQLDB, "NUL_REC") { file ->
        file.write(record("A", packed))
        assertEquals(packed, file.textOf("A"))
        val changed = packed.replace('\u0003', '\u0000')
        file.update(record("A", changed))
        assertEquals(changed, file.textOf("A"))
    }

    @Test
    fun nulKeyIsNotTheBlankKey() = withFile(TestSQLDBType.HSQLDB, "NUL_KEY") { file ->
        file.write(record("AAA", "aaa"))
        file.write(record("   ", "blank"))
        file.write(record(low, "low"))
        assertEquals("low", file.textOf(low))
        assertEquals("blank", file.textOf("   "))
        file.setll(low)
        assertEquals("low", file.read().record["T"]?.trim())
        file.setgt(low)
        assertEquals("blank", file.read().record["T"]?.trim())
        file.setll(low)
        assertEquals("low", file.readEqual(low).record["T"]?.trim())
        assertTrue(file.readEqual(low).record.isEmpty())
    }

    @Test
    fun onPostgreSqlNulIsABlank() {
        assumePostgres()
        withFile(TestSQLDBType.POSTGRES, "NUL_PG") { checkNulIsABlank(it) }
    }

    /** `reload.dialect.enabled=false` changes how the queries are written, not what the database can store. */
    @Test
    fun onPostgreSqlNulIsABlankAlsoWithTheDialectOff() {
        assumePostgres()
        val manager = managerWithDialectOff(TestSQLDBType.POSTGRES.connectionConfig)
        withFile(TestSQLDBType.POSTGRES, "NUL_PG_OFF", manager) { checkNulIsABlank(it) }
    }

    /** The same without a database: the dialect is chosen from the url, no connection is opened. */
    @Test
    fun nulCharacterDependsOnTheDatabaseNotOnTheDialectSwitch() {
        listOf(
            "jdbc:postgresql://localhost/db" to false,
            "jdbc:as400://localhost/db" to true,
            "jdbc:hsqldb:mem:db" to true
        ).forEach { (url, storesNul) ->
            val config = ConnectionConfig(fileName = "*", url = url, user = "", password = "")
            assertEquals(storesNul, SQLDBMManager(config).dialect.storesNulCharacter(), url)
            val off = managerWithDialectOff(config).dialect
            assertTrue(off is DefaultSQLDialect, url)
            assertEquals(storesNul, off.storesNulCharacter(), "$url, dialect off")
        }
    }

    private fun managerWithDialectOff(config: ConnectionConfig) =
        SQLDBMManager(config.copy(properties = config.properties + ("reload.dialect.enabled" to "false")))

    private fun assumePostgres() {
        try {
            dbManagerForTest(TestSQLDBType.POSTGRES).use { it.connection.isValid(5) }
        } catch (e: Exception) {
            Assume.assumeNoException("PostgreSQL not reachable, skipping", e)
        }
    }

    private fun checkNulIsABlank(file: SQLDBFile) {
        file.write(record("AAA", "a\u0000a"))
        file.write(record(low, "low"))
        assertEquals("a a", file.textOf("AAA"))
        file.update(record("AAA", "b\u0000b"))
        assertEquals("b b", file.textOf("AAA"))
        // the key is the blank one, for every operation that takes a key
        assertEquals("low", file.textOf(low))
        assertEquals("low", file.textOf("   "))
        assertTrue(file.setllFound(listOf(low)))
        assertTrue(file.setgtFound(listOf(low)))
        file.setll(low)
        assertEquals("low", file.readEqual(low).record["T"]?.trim())
        file.setgt(low)
        assertEquals("low", file.readPreviousEqual(low).record["T"]?.trim())
        file.setgt(low)
        assertEquals("b b", file.read().record["T"]?.trim())
        assertFalse(file.chain(low).record.isEmpty())
    }
}
