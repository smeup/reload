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

package com.smeup.dbnative.model

/**
 * @property joinRef in a join logical file, the file the field comes from (`JREF`/the file of the field in the DDS).
 * Empty: the primary file ([FileMetadata.tableName]).
 */
data class Field @JvmOverloads constructor(val name: String, val text:String = "", val numeric:Boolean = false, val joinRef: String = "")