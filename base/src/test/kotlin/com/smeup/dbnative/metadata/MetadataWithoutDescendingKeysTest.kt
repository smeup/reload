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

package com.smeup.dbnative.metadata

import com.smeup.dbnative.metadata.file.MetadataSerializer
import com.smeup.dbnative.model.copyForOpen
import org.junit.Test
import java.nio.file.Files
import kotlin.test.assertEquals

class MetadataWithoutDescendingKeysTest {

    /** Metadata written before `descendingKeys` and `implicitWhere` existed: every key is ascending, no select/omit. */
    @Test
    fun jsonWithoutDescendingKeysOpensWithAscendingKeys() {
        val dir = Files.createTempDirectory("reload-md").toFile()
        dir.resolve("OLDFILE.json").writeText(
            """{"name":"OLDFILE","tableName":"OLDTAB","fields":[{"name":"A","text":"","numeric":true},""" +
                """{"name":"B","text":"","numeric":false}],"fileKeys":["A","B"]}"""
        )
        val metadata = MetadataSerializer.jsonToMetadata(dir.path, "OLDFILE")
        assertEquals(emptySet(), metadata.descendingKeys)
        assertEquals(emptySet(), metadata.copyForOpen("OLDFILE").descendingKeys)
        assertEquals("", metadata.implicitWhere)
        assertEquals("", metadata.copyForOpen("OLDFILE").implicitWhere)
        dir.deleteRecursively()
    }
}
