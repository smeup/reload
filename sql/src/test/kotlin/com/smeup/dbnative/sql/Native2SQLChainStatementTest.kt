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
import org.junit.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * `CHAIN` uses only the first record of its result, so the statement must be capped to one row
 * where the dialect supports `FETCH FIRST` (an uncapped one makes PostgreSQL ship every row sharing
 * the key: thousands per call for a low-selectivity key). The capped statement must keep returning
 * the record IBM i returns (proof RPGPROOF16): the first one in KEY order (the key fields not given
 * by a partial-key CHAIN, in file order) and, among exact duplicates, the first arrived (RRN).
 */
class Native2SQLChainStatementTest {

    private val twoKeys = FileMetadata(
        "TWOKEYS", "TWOKEYS_TABLE", listOf(Field("K1"), Field("K2"), Field("VV")), listOf("K1", "K2")
    )
    private val oneKey = FileMetadata("ONEKEY", "ONEKEY_TABLE", listOf(Field("CODE"), Field("DESCR")), listOf("CODE"))
    private val unkeyed = FileMetadata("UNKEYED", "UNKEYED_TABLE", listOf(Field("A"), Field("B")), emptyList())

    private fun chainSql(
        metadata: FileMetadata,
        keys: List<String>,
        dialect: SQLDialect = PostgreSQLDialect(),
        hasRrnColumn: Boolean = true
    ): Pair<String, List<String>> {
        val adapter = Native2SQL(metadata, dialect, hasRrnColumn)
        adapter.setRead(ReadMethod.CHAIN, keys)
        return adapter.getSQLStatement()
    }

    @Test
    fun fullKeyChainIsOrderedByRrnAndCappedToOneRow() {
        val (sql, params) = chainSql(oneKey, listOf("A"))
        assertEquals(listOf("A"), params)
        assertTrue(sql.contains("WHERE \"CODE\" = ?"), sql)
        assertTrue(sql.endsWith(" ORDER BY \"$RRN_COLUMN\" ASC FETCH FIRST 1 ROWS ONLY"), sql)
    }

    @Test
    fun partialKeyChainIsOrderedByTheKeyFieldsNotGivenThenByRrn() {
        val (sql, params) = chainSql(twoKeys, listOf("AAA"))
        assertEquals(listOf("AAA"), params)
        assertTrue(sql.contains("WHERE \"K1\" = ?"), sql)
        assertFalse(sql.contains("\"K2\" = ?"), sql)
        assertTrue(sql.endsWith(" ORDER BY \"K2\" ASC, \"$RRN_COLUMN\" ASC FETCH FIRST 1 ROWS ONLY"), sql)
    }

    @Test
    fun completeKeyOnTwoKeyFileIsOrderedByRrnOnly() {
        val (sql, _) = chainSql(twoKeys, listOf("AAA", "010"))
        assertTrue(sql.endsWith(" ORDER BY \"$RRN_COLUMN\" ASC FETCH FIRST 1 ROWS ONLY"), sql)
    }

    @Test
    fun withoutRrnColumnOnlyTheKeyFieldsNotGivenOrderTheChain() {
        val (partial, _) = chainSql(twoKeys, listOf("AAA"), hasRrnColumn = false)
        assertTrue(partial.endsWith(" ORDER BY \"K2\" ASC FETCH FIRST 1 ROWS ONLY"), partial)
        val (full, _) = chainSql(oneKey, listOf("A"), hasRrnColumn = false)
        assertFalse(full.contains("ORDER BY"), full)
        assertTrue(full.endsWith(" FETCH FIRST 1 ROWS ONLY"), full)
    }

    @Test
    fun chainByRrnOnAnUnkeyedFileIsCappedWithoutOrder() {
        // the RRN is unique: one row at most, nothing to order
        val (sql, _) = chainSql(unkeyed, listOf("5"))
        assertFalse(sql.contains("ORDER BY"), sql)
        assertTrue(sql.endsWith(" FETCH FIRST 1 ROWS ONLY"), sql)
    }

    @Test
    fun dialectsThatDoNotOptInKeepTheUnchangedStatement() {
        // The CHAIN cursor is the one later updated/deleted: only PostgreSQL opts in (SQLDialect.capsChainToOneRow).
        for (dialect in listOf(DefaultSQLDialect(), DB2400Dialect())) {
            val (sql, _) = chainSql(twoKeys, listOf("AAA"), dialect)
            assertFalse(sql.contains("FETCH FIRST"), "${dialect::class.simpleName}: $sql")
            assertFalse(sql.contains("ORDER BY"), "${dialect::class.simpleName}: $sql")
        }
    }

    @Test
    fun pagingDisabledKeepsTheUnchangedStatement() {
        val (sql, _) = chainSql(twoKeys, listOf("AAA"), PostgreSQLDialect(pageSize = 0))
        assertFalse(sql.contains("FETCH FIRST"), sql)
        assertFalse(sql.contains("ORDER BY"), sql)
    }
}
