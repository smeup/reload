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
import com.smeup.dbnative.model.JoinMetadata
import org.junit.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * Pure SQL-text coverage of a join logical file on DB2 for i (no AS400 partition here, as in
 * [Native2SQLDirectRrnExpressionTest]). DB2 for i has no `__RNN` column: the derived table of the join takes the RRN of the
 * primary file and of the joined file from its `RRN()` function (checked on a V7R5 partition: `RRN("TABLE")` of both tables
 * of a join, the tables exposed as their names, and the derived table ordered by them), and the outer query reads the
 * `__RNN` column of the derived table, since `RRN()` cannot be applied to it.
 */
class Native2SQLJoinDB2400Test {

    private val fields = listOf(
        Field("HID", numeric = true, joinRef = "P24HDR"),
        Field("HCUST", joinRef = "P24HDR"),
        Field("DLINE", numeric = true, joinRef = "P24DET"),
        Field("DITEM", joinRef = "P24DET")
    )

    private fun metadata(joinType: String, dupSeq: List<String> = emptyList()) = FileMetadata(
        "P24J1", "P24HDR", fields, listOf("HID"),
        joinType = joinType, joins = listOf(JoinMetadata("P24HDR", "P24DET", listOf("HID=DOID"), dupSeq))
    )

    private fun sqlOf(dialect: SQLDialect, metadata: FileMetadata): String {
        val adapter = Native2SQL(metadata, dialect)
        adapter.setRead(ReadMethod.READ, emptyList())
        return adapter.getSQLStatement().first
    }

    @Test
    fun db2400DerivedTableTakesTheRrnOfEachTableFromTheRrnFunction() {
        val sql = sqlOf(DB2400Dialect(), metadata("INNER"))

        assertTrue(sql.contains("RRN(\"P24HDR\") AS \"__RNN\""), "was: $sql")
        assertTrue(sql.contains("RRN(\"P24DET\") AS \"__TIE1\""), "was: $sql")
        assertTrue(sql.contains("FROM \"P24HDR\" INNER JOIN \"P24DET\" ON \"P24HDR\".\"HID\" = \"P24DET\".\"DOID\""), "was: $sql")
        // the outer query cannot apply RRN() to the derived table: it reads its __RNN column
        assertTrue(sql.contains("\"P24HDR\".\"__RNN\" AS \"RRN__\""), "was: $sql")
        assertTrue(sql.contains("\"__TIE1\" AS \"TIE1__\""), "was: $sql")
        assertFalse(sql.contains("\"P24DET\".\"__RNN\""), "was: $sql")
        assertTrue(sql.endsWith(") AS \"P24HDR\"") || sql.contains(") AS \"P24HDR\" "), "was: $sql")
    }

    @Test
    fun db2400LeftJoinGivesZeroForTheRrnOfAMissingRecord() {
        val sql = sqlOf(DB2400Dialect(), metadata("LEFT"))

        assertTrue(sql.contains("COALESCE(RRN(\"P24DET\"), 0) AS \"__TIE1\""), "was: $sql")
        assertTrue(sql.contains("LEFT JOIN \"P24DET\""), "was: $sql")
    }

    @Test
    fun db2400OrdersTheRecordsOfAKeyByPrimaryRrnThenDupSeqThenJoinedRrn() {
        val adapter = Native2SQL(metadata("INNER", listOf("DLINE")), DB2400Dialect())
        adapter.setRead(ReadMethod.READ, emptyList())
        val sql = adapter.getSQLStatement().first

        assertTrue(sql.contains("\"P24DET\".\"DLINE\" AS \"__TIE1\""), "was: $sql")
        assertTrue(sql.contains("RRN(\"P24DET\") AS \"__TIE2\""), "was: $sql")
        assertTrue(sql.contains("\"RRN__\" ASC, \"TIE1__\" ASC, \"TIE2__\" ASC"), "was: $sql")
    }

    @Test
    fun otherDialectsKeepTheRnnColumnOfEachTable() {
        val sql = sqlOf(DefaultSQLDialect(), metadata("INNER"))

        assertTrue(sql.contains("\"P24HDR\".\"__RNN\" AS \"__RNN\""), "was: $sql")
        assertTrue(sql.contains("\"P24DET\".\"__RNN\" AS \"__TIE1\""), "was: $sql")
        assertFalse(sql.contains("RRN("), "was: $sql")
    }
}
