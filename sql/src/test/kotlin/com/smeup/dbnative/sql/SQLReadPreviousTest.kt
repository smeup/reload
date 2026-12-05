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

import com.smeup.dbnative.sql.utils.*
import org.junit.AfterClass
import org.junit.BeforeClass
import org.junit.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class SQLReadPreviousTest {

    companion object {

        private lateinit var dbManager: SQLDBMManager
        
        @BeforeClass
        @JvmStatic
        fun setUp() {
            dbManager = dbManagerForTest()
            createAndPopulateMunicipalityTable(dbManager)
            createAndPopulateEmployeeTable(dbManager)
        }

        @AfterClass
        @JvmStatic
        fun tearDown() {
            dbManager.close()
            destroyDatabase()
        }
    }

    @Test
    fun findRecordsIfSetllFromLastRecord() {
        val dbFile = dbManager.openFile(EMPLOYEE_TABLE_NAME)
        assertTrue(dbFile.setll("200340"))
        assertEquals("HELENA WONG", getEmployeeName(dbFile.readPrevious().record))
        assertEquals("MICHELLE SPRINGER", getEmployeeName(dbFile.readPrevious().record))
        dbManager.closeFile(EMPLOYEE_TABLE_NAME)
    }

    @Test
    fun findRecordsIfSetGtFromLastRecord() {
        val dbFile = dbManager.openFile(EMPLOYEE_TABLE_NAME)
        assertTrue(dbFile.setgt("200340"))
        assertEquals("ROY ALONZO", getEmployeeName(dbFile.readPrevious().record))
        assertEquals("HELENA WONG", getEmployeeName(dbFile.readPrevious().record))
        assertEquals("MICHELLE SPRINGER", getEmployeeName(dbFile.readPrevious().record))
        dbManager.closeFile(EMPLOYEE_TABLE_NAME)
    }

    @Test
    fun setllReadpe() {
        val dbFile = dbManager.openFile(MUNICIPALITY_TABLE_NAME)
        assertTrue(dbFile.setll(buildMunicipalityKey("IT", "LOM", "BS", "ERBUSCO")))
        assertEquals("EDOLO", getMunicipalityName(dbFile.readPreviousEqual(buildMunicipalityKey("IT", "LOM")).record))
        dbManager.closeFile(MUNICIPALITY_TABLE_NAME)
    }

    @Test
    fun setgtReadpe() {
        val dbFile = dbManager.openFile(MUNICIPALITY_TABLE_NAME)
        assertTrue(dbFile.setgt(buildMunicipalityKey("IT", "LOM", "BS", "ERBUSCO")))
        assertEquals("ERBUSCO", getMunicipalityName(dbFile.readPreviousEqual(buildMunicipalityKey("IT", "LOM")).record))
        dbManager.closeFile(MUNICIPALITY_TABLE_NAME)
    }

    /**
     * READPE with keys different from those of the last positioning is not an error: as on IBM i
     * (docs/ibmi-proof/RPGPROOF15 in smeuperp) the record reached is compared with the READPE keys, the
     * read ends in *EOF when they differ.
     */
    @Test
    fun readPreviousEqualWithKeysDifferentFromPositioningEndsInEof() {
        val dbFile = dbManager.openFile(MUNICIPALITY_TABLE_NAME)
        assertTrue(dbFile.setgt(buildMunicipalityKey("IT", "LOM", "BS")))
        var result = dbFile.readPreviousEqual(buildMunicipalityKey("IT", "LOM", "BS"))
        assertEquals("ZONE", getMunicipalityName(result.record))
        // the previous record is still IT-LOM-BS, not IT-CAL-CS
        result = dbFile.readPreviousEqual(buildMunicipalityKey("IT", "CAL", "CS"))
        assertTrue(result.record.isEmpty())
        assertTrue(dbFile.eof())

        // a new positioning restarts the read, as before
        assertTrue(dbFile.setgt(buildMunicipalityKey("IT", "CAL", "CS")))
        result = dbFile.readPreviousEqual(buildMunicipalityKey("IT", "CAL", "CS"))
        assertEquals("ZUMPANO", getMunicipalityName(result.record))

        dbManager.closeFile(MUNICIPALITY_TABLE_NAME)
    }

    /**
     * READPE with keys different from those of the last positioning, and matching the record reached, returns
     * that record.
     */
    @Test
    fun readPreviousEqualWithKeysDifferentFromPositioningReturnsTheMatchingRecord() {
        val dbFile = dbManager.openFile(MUNICIPALITY_TABLE_NAME)
        // positioned with 3 keys, read with 4: the record before IT-LOM-BS is IT-LOM-BS-ZONE
        assertTrue(dbFile.setgt(buildMunicipalityKey("IT", "LOM", "BS")))
        val result = dbFile.readPreviousEqual(buildMunicipalityKey("IT", "LOM", "BS", "ZONE"))
        assertEquals("ZONE", getMunicipalityName(result.record))
        assertFalse(dbFile.eof())
        dbManager.closeFile(MUNICIPALITY_TABLE_NAME)
    }

    @Test
    fun setgtReadp() {
        val dbFile = dbManager.openFile(MUNICIPALITY_TABLE_NAME)
        assertTrue(dbFile.setgt(buildMunicipalityKey("IT", "CAL", "CS")))
        val result = dbFile.readPrevious()
        assertEquals("ZUMPANO", getMunicipalityName(result.record))
        dbManager.closeFile(MUNICIPALITY_TABLE_NAME)
    }


}
