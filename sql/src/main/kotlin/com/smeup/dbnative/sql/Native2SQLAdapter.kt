package com.smeup.dbnative.sql

import com.smeup.dbnative.file.Record
import com.smeup.dbnative.model.FileMetadata
import com.smeup.dbnative.model.Field
import java.lang.Exception

enum class PositioningMethod {
    SETLL, SETGT;
}

enum class ReadMethod(val forward: Boolean) {
    READE(true), READPE(false), READP(false), READ(true), CHAIN(true);
}

enum class SortOrder(val symbol: String) {
    ASCEDING("ASC"), DESCENDING("DESC");
}

class PositioningInstruction(val method: PositioningMethod, val keys: List<String>) {
    init {
        require(keys.isNotEmpty()) {
            "No keys specified for positioning instruction $method"
        }
    }
}

class ReadInstruction(var method: ReadMethod, var keys: List<String>) {
    constructor(method: ReadMethod) : this(method, emptyList()) {
        require(admitEmptyKeys()) {
            "Keys are mandatory for read instruction $method "
        }
    }

    fun admitEmptyKeys() = method == ReadMethod.READ || method == ReadMethod.READP
}

/** Output alias of a row's Relative Record Number: every query projects
 *  [SQLDialect.rrnSelectExpression] `AS "RRN__"` (see [Native2SQL.outerColumns]), keyed or not,
 *  so callers can read back the RRN of whatever row was read. In RRN mode (i.e.
 *  `fileMetadata.fileKeys` is empty) it is also the logical key CHAIN/SETLL/SETGT/READE/READPE
 *  position by. Only an alias: never a real column in the physical table. Internal (not private)
 *  so [SQLDBFile] can strip it out of the RPG-visible [com.smeup.dbnative.file.Record] and read it
 *  into [com.smeup.dbnative.file.Result.rrn] instead. */
internal const val RRN_COLUMN = "RRN__"

/** Growth of the page size at each resume of a paged read, and its cap (times [SQLDialect.pageSize]). */
private const val PAGE_GROWTH = 10
private const val MAX_PAGE_FACTOR = 100

/** Name of the column that makes a table a *session table*: it holds the id of the session that owns
 *  each row (see `ConnectionProvider.currentSessionIdOrNull`). Like `__RNN` it is a convention column
 *  that is not part of the RPG-visible [FileMetadata.fields]: reload fills it on WRITE and restricts
 *  every read, update and delete to the current session. */
internal const val SESSION_ID_COLUMN = "__SID"

class Native2SQL(
    val fileMetadata: FileMetadata,
    private val dialect: SQLDialect = DefaultSQLDialect(),
    /** Whether the table actually has the `__RNN` convention column (probed once by [SQLDBFile]
     *  at file open - see [SQLDialect.requiresRrnColumn]). When false, [outerColumns] omits the
     *  RRN projection entirely (so [com.smeup.dbnative.file.Result.rrn] just stays null) and
     *  [checkKeys] fails fast, rather than than letting a query fail with "column ... does not
     *  exist", if the caller actually tries to address a row by RRN. */
    private val hasRrnColumn: Boolean = true,
    /** Session id of a session table (a table with the [SESSION_ID_COLUMN] column, see [SQLDBFile]),
     *  null for an ordinary table. When not null every statement built here is restricted to the
     *  rows of that session: `"__SID" = ?` is added to its `WHERE`, with the value bound first. */
    private val sessionId: String? = null
) {
    /** `"__SID" = ?` for a session table, null otherwise. */
    private val sessionPredicate: String? = sessionId?.let { "\"$SESSION_ID_COLUMN\" = ?" }

    /**
     * What every read of the file is restricted to: the rows of the session ([sessionPredicate]) and, for a logical file
     * with select/omit, the rows that meet its rules ([FileMetadata.implicitWhere], written as it is: the metadata is a
     * trusted source). As on IBM i, a record the rules leave out is not read, not found by CHAIN and not seen by
     * `%EQUAL`, whatever the positioning; writes go by RRN and are not restricted (a record written through the
     * logical that its rules leave out is stored, and not read back through it). The session predicate comes first, so
     * that its value stays the first bound parameter ([withSessionParam]); the rules bind none. Null: no restriction.
     */
    private val filePredicate: String? =
        listOfNotNull(sessionPredicate, fileMetadata.implicitWhere.takeIf { it.isNotBlank() }?.let { "($it)" })
            .joinToString(" AND ").ifEmpty { null }

    /** [where] restricted by [filePredicate] (a no-op for an ordinary table). [where] is wrapped in parentheses
     *  because the dialects may produce `OR` conditions. */
    private fun restrictedToSession(where: String): String =
        if (filePredicate == null) where else "$filePredicate AND ($where)"

    /** [params] preceded by the session id, matching [restrictedToSession] / [sessionPredicate]. */
    private fun withSessionParam(params: List<String>): List<String> =
        if (sessionId == null) params else listOf(sessionId) + params

    private var lastReadInstruction: ReadInstruction? = null
    private var lastPositioningInstruction: PositioningInstruction? = null

    /** Logical key (see [effectiveKeys]) of the record retrieved by the last successful CHAIN, null otherwise.
     *  It lets a READ/READP issued right after the CHAIN continue from that record, as on IBM i. */
    private var lastChainedKeys: List<String>? = null

    /** RRN of the record of [lastChainedKeys] (null for unkeyed files, or when the table has no `__RNN`). */
    private var lastChainedRrn: String? = null

    /** Set by the READ/READP... issued right after a CHAIN: RRN of the chained record. While set, the positioning
     *  query also returns the records with the SAME key as the chained one that follow (precede) it by RRN, so
     *  duplicate keys are not skipped. Cleared by any new positioning, by CHAIN and by the page resume. */
    private var continuationRrn: String? = null

    /** State before the last CHAIN, to put it back when the CHAIN finds nothing (see [chainNotFound]). */
    private class StateBeforeChain(
        val read: ReadInstruction?,
        val positioning: PositioningInstruction?,
        val continuationRrn: String?
    )
    private var stateBeforeChain: StateBeforeChain? = null

    /** True when this file is unkeyed (arrival-sequence): CHAIN/SETLL/SETGT/READE/READPE
     *  operate by Relative Record Number instead of by key. */
    private val rrnMode: Boolean = fileMetadata.fileKeys.isEmpty()

    /** The column name(s) every key-column-driven code path below should use: the real file
     *  keys, or (RRN mode) the single synthetic RRN column. */
    private val effectiveKeys: List<String> = if (rrnMode) listOf(RRN_COLUMN) else fileMetadata.fileKeys

    /** One flag per [effectiveKeys]: true for a key declared `DESCEND` ([FileMetadata.descendingKeys]). */
    private val descending: List<Boolean> = effectiveKeys.map { !rrnMode && it in fileMetadata.descendingKeys }

    /** True when at least one key is `DESCEND`: positioning then needs a comparison per key (see [buildDialectPositioningSQL]). */
    private val hasDescendingKey: Boolean = descending.any { it }

    /** `ASC`/`DESC` of the key at [index] for a read in key order ([forward]) or in reverse key order. */
    private fun keyOrder(index: Int, forward: Boolean): String = if (forward != descending[index]) "ASC" else "DESC"

    /**
     * Build values replacements for store procedures settings empty numerics values as 0
     */
    private fun buildReplacements(values: List<String>): MutableList<String> {
        return values.mapIndexed { index, s ->
            s.ifEmpty {
                if (isNumeric(effectiveKeys[index])) {
                    "0"
                } else {
                    ""
                }
            }
        }.toMutableList()
    }

    private fun isNumeric(fieldName: String): Boolean {
        if (fieldName == RRN_COLUMN) return true
        val field = fileMetadata.fields.find { it.name == fieldName }
        return field?.numeric ?: false
    }

    private fun quotedTableName(): String = "\"${fileMetadata.tableName}\""

    /** [SQLDialect.rrnSelectExpression] for this file's table - a complete SQL expression, not a
     *  bare identifier - but only consulted as a *key* in RRN mode: a keyed file's positioning is
     *  always by its real key columns, never by RRN, so outside RRN mode this is null. (The RRN is
     *  still projected as an output column for keyed files too, see [outerColumns].) No `FROM`
     *  restructuring is needed either way, so the query's `ResultSet` stays updatable. */
    private fun directRrnExpr(): String? = if (rrnMode) dialect.rrnSelectExpression(quotedTableName()) else null

    /** SQL fragment identifying the effective key at [index], for use directly inside a `WHERE`/
     *  `ORDER BY` clause: [directRrnExpr] (RRN mode) used raw/unquoted since it's already a
     *  complete SQL expression rather than a bare identifier; otherwise the quoted column
     *  identifier of the real file key. RRN mode is always single-key (see [checkKeys]), so
     *  [index] is only ever meaningful for keyed files. */
    private fun keyExpr(index: Int): String = directRrnExpr() ?: "\"${effectiveKeys[index]}\""

    /** Bound-parameter placeholder to pair with [keyExpr]'s output at the same [index]: a plain
     *  `?` for a real key column, or [SQLDialect.rrnParameterPlaceholder] when [keyExpr] is
     *  [directRrnExpr] - see that placeholder's kdoc for why a direct RRN comparison sometimes
     *  needs one (PostgreSQL's `__RNN` is a real `bigint` column). */
    private fun placeholderFor(index: Int): String = if (directRrnExpr() != null) dialect.rrnParameterPlaceholder() else "?"

    /** Outer SELECT column list: the RPG-visible fields, plus the row's RRN
     *  ([SQLDialect.rrnSelectExpression] aliased [RRN_COLUMN]), so callers (page-resume, key-match,
     *  and ordinary reads) can read the current row's RRN back out - for keyed and unkeyed files
     *  alike. */
    private fun outerColumns(): String {
        val fieldColumns = fileMetadata.fields.map { "\"${it.name}\"" }
        if (!hasRrnColumn) return fieldColumns.joinToString(", ")
        val rrnColumn = "${dialect.rrnSelectExpression(quotedTableName())} AS \"$RRN_COLUMN\""
        return (fieldColumns + rrnColumn).joinToString(", ")
    }

    private fun checkPositioning() {
        requireNotNull(lastPositioningInstruction) {
            "No positioning instruction found"
        }
    }

    private fun checkKeys(keys: List<String>) {
        if (rrnMode) {
            // Only when a caller actually supplies an RRN value to address a row by (CHAIN/SETLL/
            // SETGT/READE/READPE) - a plain unkeyed READ/READP passes an empty list here and never
            // touches the RRN column at all (see getReadCoherentSql), so it must stay unaffected.
            require(keys.isEmpty() || hasRrnColumn) {
                "Cannot perform a Relative Record Number access on unkeyed file '${fileMetadata.name}': " +
                    "no \"__RNN\" identity column found on table \"${fileMetadata.tableName}\""
            }
            require(keys.size <= 1) {
                "Relative Record Number access takes at most one positioning/read value (the RRN), got $keys"
            }
        } else {
            require(keys.size <= fileMetadata.fileKeys.size) {
                "Number of metadata keys $fileMetadata.fileKeys less than number of positioning/read keys $keys"
            }
        }
    }

    private fun checkRead() {
        requireNotNull(lastReadInstruction) {
            "No read instruction found"
        }
    }

    private fun checkReadKeys() {
        checkRead()
        require(lastReadInstruction!!.keys.isNotEmpty()) {
            "No keys specified for read instruction ${lastReadInstruction!!.method}"
        }
    }

    private fun checkInstructions() {
        //checkPositioning()
        checkRead()
    }

    fun setPositioning(method: PositioningMethod, keys: List<String>) {
        checkKeys(keys)
        lastPositioningInstruction = PositioningInstruction(method, keys)
        lastReadInstruction = null
        lastChainedKeys = null
        lastChainedRrn = null
        continuationRrn = null
    }

    /**
     * To be called after a CHAIN that found [record] (the record as read, RRN_COLUMN included).
     * A following READ/READE (READP/READPE) returns the record after (before) it, like on IBM i.
     */
    fun setChainedRecord(record: Record) {
        lastChainedKeys = effectiveKeys.map { record[it].orEmpty() }
        lastChainedRrn = if (rrnMode || !hasRrnColumn) null else record[RRN_COLUMN]?.trim()?.takeIf { it.isNotEmpty() }
        stateBeforeChain = null
    }

    /**
     * To be called after a CHAIN that found nothing: on IBM i the file position is left as it was before the CHAIN.
     * [previousRecord] is the last record read before the CHAIN (null if none).
     */
    fun chainNotFound(previousRecord: Record?) {
        val before = stateBeforeChain
        stateBeforeChain = null
        lastChainedKeys = null
        lastChainedRrn = null
        continuationRrn = null
        when {
            before == null || (before.read == null && before.positioning == null) -> clear()
            before.read == null -> {
                // SETLL/SETGT still waiting for its read
                lastPositioningInstruction = before.positioning
                lastReadInstruction = null
                continuationRrn = before.continuationRrn
            }
            previousRecord != null -> {
                // something was read: continue from the last record read, as after a successful CHAIN of it
                lastReadInstruction = ReadInstruction(ReadMethod.CHAIN, emptyList())
                setChainedRecord(previousRecord)
            }
            else -> clear()
        }
    }

    /**
     * Check key list:
     * - If passed key are less then file metadata keys fill missing var with empty values
     * - If a key is numeric and is empty, set its value to 0
     */
    private fun checkEmptyKeys(keys: List<String>): List<String> {
        val result = mutableListOf<String>()

        result.addAll(keys)
        val lostKeys = fileMetadata.fileKeys.size - result.size
        repeat(lostKeys) {
            result.add("")
        }

        val checkedResult = mutableListOf<String>()
        result.forEachIndexed { index, s ->
            if (s.isNullOrEmpty()) {
                if (isNumeric(fileMetadata.fileKeys.get(index))) {
                    checkedResult.add("0")
                } else {
                    checkedResult.add("")
                }
            } else {
                checkedResult.add(s)
            }
        }

        return checkedResult
    }

    /*
     * @return true if read method need new query execution
     */
    fun setRead(method: ReadMethod, keys: List<String>? = null): Boolean {
        checkKeys(keys ?: emptyList())
        var executeQuery = false
        val chainedKeys = lastChainedKeys
        if (method == ReadMethod.CHAIN) {
            stateBeforeChain = StateBeforeChain(lastReadInstruction, lastPositioningInstruction, continuationRrn)
        } else {
            stateBeforeChain = null
        }
        if (chainedKeys != null && lastReadInstruction?.method == ReadMethod.CHAIN && method != ReadMethod.CHAIN) {
            // READ/READE/READP/READPE right after a successful CHAIN: the chained record is the current one, so
            // continue from it (forward: strictly after, backward: strictly before), as a SETGT/SETLL on its key
            // would, and (keyed file with __RNN) following the duplicates of that key by RRN.
            lastPositioningInstruction = PositioningInstruction(
                if (method.forward) PositioningMethod.SETGT else PositioningMethod.SETLL, chainedKeys)
            continuationRrn = lastChainedRrn
            lastReadInstruction = null
        }
        lastChainedKeys = null
        lastChainedRrn = null
        when (method) {
            // READE/READPE with keys different from those of the last positioning (SETLL/SETGT) are legal: as on
            // IBM i the record reached is compared with the READE/READPE keys (lastReadMatchRecord) and the
            // read ends in *EOF when they differ, it does not fail (docs/ibmi-proof/RPGPROOF15 in smeuperp).
            ReadMethod.READPE, ReadMethod.READE -> Unit

            ReadMethod.READP -> checkPositioning()
            ReadMethod.CHAIN -> {
                lastPositioningInstruction = null
                continuationRrn = null
                executeQuery = true
            }
        }
        require(lastReadInstruction == null || method == ReadMethod.CHAIN || method == lastReadInstruction!!.method) {
            "read operation " + method + " is allowed immediatly after positioning or after a same method read instruction"
        }
        if (lastReadInstruction == null) {
            executeQuery = true
        }
        lastReadInstruction = ReadInstruction(method, keys ?: emptyList())
        return executeQuery
    }

    fun clear() {
        lastReadInstruction = null
        lastPositioningInstruction = null
        lastChainedKeys = null
        lastChainedRrn = null
        continuationRrn = null
        stateBeforeChain = null
    }

    fun getLastKeys() =
        lastReadInstruction?.keys ?: lastPositioningInstruction?.keys ?: throw Exception("Keys not yet set")

    fun isLastOperationSet() = lastReadInstruction == null

    fun lastReadMatchRecord(record: Record): Boolean {

        if (lastReadInstruction!!.keys.isEmpty()) {
            return true
        }

        lastReadInstruction!!.keys.mapIndexed { index, value ->
            val keyname = effectiveKeys.get(index)
            if (record[keyname]?.trim() != value.trim()) {
                return false
            }
        }
        return true
    }


    private fun getSortOrder(): SortOrder {
        checkInstructions()
        return if (lastReadInstruction!!.method.forward) SortOrder.ASCEDING else SortOrder.DESCENDING
    }

    private fun getComparison(): Pair<Comparison, Comparison> {
        checkInstructions()
        return if (lastPositioningInstruction == null) {
            return Pair(Comparison.EQ, Comparison.GT)
        } else if (lastReadInstruction!!.method.forward) {
            when (lastPositioningInstruction!!.method) {
                PositioningMethod.SETLL -> return Pair(Comparison.EQ, Comparison.GT)
                PositioningMethod.SETGT -> return Pair(Comparison.GT, Comparison.GT)
            }
        } else {
            when (lastPositioningInstruction!!.method) {
                PositioningMethod.SETLL -> return Pair(Comparison.LT, Comparison.LT)
                PositioningMethod.SETGT -> return Pair(Comparison.LE, Comparison.LT)
            }
        }
    }

    /**
     * ` ORDER BY` of the CHAIN statement when it is capped to one row ([getSQLStatement]): the key fields
     * not given by the CHAIN ([givenKeys] is how many are, in file order), then the RRN for exact
     * duplicates, so the single row is the one IBM i returns. Empty when nothing can order it: an
     * unkeyed file (RRN mode: the RRN is unique), or a full-key CHAIN on a table without the RRN column.
     */
    private fun chainOrderBy(givenKeys: Int): String {
        if (rrnMode) return ""
        val order = (givenKeys until effectiveKeys.size).map { "\"${effectiveKeys[it]}\" ${keyOrder(it, true)}" } +
                listOfNotNull("\"$RRN_COLUMN\" ASC".takeIf { hasRrnColumn })
        return if (order.isEmpty()) "" else order.joinToString(prefix = " ORDER BY ", separator = ", ")
    }

    private fun getSQLOrderByClause(): String {
        val forward = getSortOrder() == SortOrder.ASCEDING
        return effectiveKeys.indices.joinToString(
            prefix = "ORDER BY ",
            separator = ", "
        ) { "${keyExpr(it)} ${keyOrder(it, forward)}" }
    }

    /** For RRN mode with a [directRrnExpr] only (DB2, PostgreSQL): the single-fragment equivalent
     *  of [SQLDialect.buildPositioningConditions], built directly off the raw expression instead
     *  of a quoted identifier. RRN-mode positioning is always exactly one key (see [checkKeys]),
     *  so the general multi-key UNION strategy [SQLDialect.buildPositioningConditions] exists for
     *  is unneeded here - just one `<expr> <cmp> <placeholder>` fragment. */
    private fun buildRrnDirectPositioningConditions(
        expr: String,
        positioningKey: String,
        method: PositioningMethod,
        forward: Boolean
    ): List<Pair<String, List<String>>> {
        val (cmp, _) = comparisonFor(method, forward)
        return listOf(Pair("$expr ${cmp.symbol} ${dialect.rrnParameterPlaceholder()}", buildReplacements(listOf(positioningKey))))
    }

    /** Records with exactly the key [keys] that come after ([forward]) / before the record with RRN [rrn]. */
    private fun sameKeyByRrn(keys: List<String>, rrn: String, forward: Boolean): Pair<String, List<String>> {
        val sameKey = effectiveKeys.joinToString(" AND ") { "\"$it\" = ?" }
        val cmp = if (forward) Comparison.GT else Comparison.LT
        val where = "$sameKey AND ${dialect.rrnSelectExpression(quotedTableName())} ${cmp.symbol} ${dialect.rrnParameterPlaceholder()}"
        return Pair(where, buildReplacements(keys) + rrn)
    }

    /** Records after ([forward]) / before the record with key [keys] and RRN [rrn], in key then RRN order, as one
     *  row-value comparison (see [SQLDialect.continuesByRowValue]). */
    private fun afterKeyAndRrn(keys: List<String>, rrn: String, forward: Boolean): Pair<String, List<String>> {
        val lhs = (effectiveKeys.map { "\"$it\"" } + dialect.rrnSelectExpression(quotedTableName())).joinToString(", ", "(", ")")
        val rhs = (effectiveKeys.map { "?" } + dialect.rrnParameterPlaceholder()).joinToString(", ", "(", ")")
        val cmp = if (forward) Comparison.GT else Comparison.LT
        return Pair("$lhs ${cmp.symbol} $rhs", buildReplacements(keys) + rrn)
    }

    /**
     * For a file with a key declared `DESCEND`: the records after ([forward]) / before the position [keys] (then, with
     * [rrn], after/before that RRN among the duplicates of the key) as ONE predicate, the lexicographic comparison
     * written out key by key, each key in its own direction: `k1 >= ? AND (k1 > ? OR (k2 <= ? AND (k2 < ? OR ...)))`
     * (`<` on a descending key). One row-value comparison cannot mix directions, and the per-key UNION makes the
     * engine read and sort the whole key range before `FETCH FIRST` (75 ms per page on 85k rows of PostgreSQL); the
     * leading bound of this predicate lets it walk the key index and stop at the page (0.3 ms).
     */
    private fun lexicographicCondition(
        keys: List<String>,
        method: PositioningMethod,
        forward: Boolean,
        rrn: String?
    ): Pair<String, List<String>> {
        val (lastCmp, strictCmp) = comparisonFor(method, forward)
        val values = buildReplacements(keys)
        val levels = keys.indices.map { Triple("\"${effectiveKeys[it]}\"", "?", values[it]) to descending[it] } +
            listOfNotNull(rrn?.let { Triple(dialect.rrnSelectExpression(quotedTableName()), dialect.rrnParameterPlaceholder(), it) to false })
        fun directed(cmp: Comparison, desc: Boolean) = if (desc) cmp.reversed() else cmp
        val (last, lastDesc) = levels.last()
        var where = "${last.first} ${directed(if (rrn != null) strictCmp else lastCmp, lastDesc).symbol} ${last.second}"
        var params = listOf(last.third)
        for ((level, desc) in levels.dropLast(1).asReversed()) {
            val (lhs, placeholder, value) = level
            val strict = directed(strictCmp, desc)
            where = "$lhs ${strict.inclusive().symbol} $placeholder AND ($lhs ${strict.symbol} $placeholder OR $where)"
            params = listOf(value, value) + params
        }
        return Pair(where, params)
    }

    private fun buildDialectPositioningSQL(columns: String, tableName: String, forward: Boolean): Pair<String, List<String>> {
        val inst = lastPositioningInstruction!!
        val tieBreakRrn = continuationRrn?.takeIf { !rrnMode && hasRrnColumn }
        val fullKey = inst.keys.size == effectiveKeys.size
        // one row-value comparison cannot mix directions: a file with a DESCEND key uses the expanded comparison
        val byRowValue = tieBreakRrn != null && dialect.continuesByRowValue() && fullKey && !hasDescendingKey
        val rrnInCondition = hasDescendingKey && tieBreakRrn != null && fullKey
        val conditions = when {
            byRowValue -> listOf(afterKeyAndRrn(inst.keys, tieBreakRrn!!, forward))
            hasDescendingKey -> listOf(lexicographicCondition(inst.keys, inst.method, forward, tieBreakRrn.takeIf { rrnInCondition }))
            else -> directRrnExpr()?.let { expr ->
                buildRrnDirectPositioningConditions(expr, inst.keys[0], inst.method, forward)
            } ?: dialect.buildPositioningConditions(effectiveKeys, inst.keys, inst.method, forward, ::buildReplacements)
        }
        val allConditions = if (tieBreakRrn == null || byRowValue || rrnInCondition) conditions else conditions + sameKeyByRrn(inst.keys, tieBreakRrn, forward)
        var sql = allConditions.joinToString(" UNION ") { (where, _) ->
            "SELECT $columns FROM $tableName WHERE ${restrictedToSession(where)}"
        } + " ${getSQLOrderByClause()}"
        if (tieBreakRrn != null || pagedByRrn) {
            // duplicates of a key are read in RRN order (arrival order): needed by the chain continuation and by the
            // page resume, which both continue after a row by RRN
            sql += ", \"$RRN_COLUMN\" ${getSortOrder().symbol}"
        }
        pageSize()?.let { sql += " FETCH FIRST $it ROWS ONLY" }
        return Pair(sql, allConditions.flatMap { withSessionParam(it.second) })
    }

    /**
     * True while a positioning-based query (bounded by [SQLDialect.pageSize] and thus subject to
     * transparent page resume) is the active read path, as opposed to CHAIN or an un-positioned
     * full-table READ, neither of which go through [buildDialectPositioningSQL].
     */
    /** Capped positioning queries of a keyed file with `__RNN` are ordered by key and RRN, see [getResumeSqlStatement]. */
    private val pagedByRrn: Boolean get() = !rrnMode && hasRrnColumn && dialect.pageSize() != null

    fun hasPositioning(): Boolean = lastPositioningInstruction != null

    /** True while the active query is the capped plain READ of a keyed file (see [getReadCoherentSql]). */
    private var pagedPlainRead = false

    /** True when the active query is capped by [SQLDialect.pageSize] and can go on with [getResumeSqlStatement]. */
    fun isPaged(): Boolean = hasPositioning() || pagedPlainRead

    /** Pages resumed so far by the active query: each resume asks for [PAGE_GROWTH] times more rows, up to
     *  [MAX_PAGE_FACTOR] times [SQLDialect.pageSize]. A read that stops early keeps the small first page (PostgreSQL
     *  walks the key index); a read that goes on to the end of the file needs a few queries instead of one per page. */
    private var pageFactor = 1

    /** Rows asked by the active query (null: not capped). */
    fun pageSize(): Int? = dialect.pageSize()?.let { it * pageFactor }

    /**
     * Builds the SQL to continue a positioning-based scan once its current page (capped by
     * [SQLDialect.pageSize]) is exhausted, seeking strictly past [lastRecord] in the current read
     * direction. Replaces [lastPositioningInstruction] but deliberately leaves [lastReadInstruction]
     * untouched (unlike [setPositioning]) so the caller-visible read cycle (e.g. the original
     * readEqual key filter) is unaffected by this internal repage.
     */
    fun getResumeSqlStatement(lastRecord: Record): Pair<String, List<String>> {
        if (!pagedPlainRead) checkPositioning()
        pagedPlainRead = false
        pageFactor = minOf(pageFactor * PAGE_GROWTH, MAX_PAGE_FACTOR)
        val forward = lastReadInstruction!!.method.forward
        val resumeMethod = if (forward) PositioningMethod.SETGT else PositioningMethod.SETLL
        val resumeKeys = effectiveKeys.map { lastRecord[it].orEmpty() }
        lastPositioningInstruction = PositioningInstruction(resumeMethod, resumeKeys)
        // the page may have ended in the middle of the rows that share the key of the last one: the rows of that key
        // that follow it (precede it, backward) by RRN are still to be read, so the resume goes on after its RRN and
        // not after its key (file without __RNN: not possible, the resume stays strictly after the key)
        continuationRrn = if (pagedByRrn) lastRecord[RRN_COLUMN]?.trim()?.takeIf { it.isNotEmpty() } else null
        return buildDialectPositioningSQL(outerColumns(), quotedTableName(), forward)
    }

    /**
     * SQL behind `%EQUAL` after a SETLL: it only has to tell whether at least one row has the
     * positioned key, and [SQLDBFile.equal] reads just the first row of the result. Without a cap
     * the driver may ship every matching row (PostgreSQL does, with no fetch size), which for a
     * low-selectivity key is thousands of rows per SETLL. Capped to one row with the same
     * `FETCH FIRST` the dialect already accepts for paging ([SQLDialect.pageSize] non-null), so a
     * dialect that opted out of `FETCH FIRST` keeps the uncapped statement.
     */
    fun getReadSqlStatement(): Pair<String, List<String>> {
        checkPositioning()
        val n = lastPositioningInstruction!!.keys.size
        var sql = getSQL(
            outerColumns(),
            (0 until n).map { keyExpr(it) },
            (0 until n).map { placeholderFor(it) },
            Comparison.EQ,
            quotedTableName(),
            filePredicate
        )
        dialect.pageSize()?.let { sql += " FETCH FIRST 1 ROWS ONLY" }
        return Pair(sql, withSessionParam(lastPositioningInstruction!!.keys))
    }

    /**
     * The query that returns a row when the file has a record at or after ([PositioningMethod.SETLL]) / after
     * ([PositioningMethod.SETGT]) [keys] in its key order, among the records it can read: `%FOUND` after SETLL/SETGT
     * (verified on IBM i, jariko issue 859). Ordered by key, so the engine walks the key index and stops at the first
     * row, found or not. On a keyed file the condition is always [lexicographicCondition], whose leading bound is
     * strict for SETGT: the `>=` + `NOT (key = ?)` of [PostgreSQLDialect] would first walk every record with the key
     * (0.5 ms instead of 0.04 ms for 850 duplicates, the partial key of MUDB043L). It does not depend on, nor change,
     * the state of the file.
     */
    fun getPositionFoundSqlStatement(method: PositioningMethod, keys: List<String>): Pair<String, List<String>> {
        checkKeys(keys)
        val conditions = when {
            !rrnMode -> listOf(lexicographicCondition(keys, method, true, null))
            else -> directRrnExpr()?.let { expr -> buildRrnDirectPositioningConditions(expr, keys[0], method, true) }
                ?: dialect.buildPositioningConditions(effectiveKeys, keys, method, true, ::buildReplacements)
        }
        val columns = effectiveKeys.indices.joinToString(", ") { keyExpr(it) }
        var sql = conditions.joinToString(" UNION ALL ") { (where, _) ->
            "SELECT $columns FROM ${quotedTableName()} WHERE ${restrictedToSession(where)}"
        } + effectiveKeys.indices.joinToString(prefix = " ORDER BY ", separator = ", ") { "${keyExpr(it)} ${keyOrder(it, true)}" }
        dialect.pageSize()?.let { sql += " FETCH FIRST 1 ROWS ONLY" }
        return Pair(sql, conditions.flatMap { withSessionParam(it.second) })
    }

    fun getSQLStatement(): Pair<String, List<String>> {
        pagedPlainRead = false
        pageFactor = 1
        when (lastReadInstruction!!.method) {
            ReadMethod.CHAIN -> {
                checkReadKeys()
                val n = lastReadInstruction!!.keys.size
                var sql = getSQL(
                    outerColumns(),
                    (0 until n).map { keyExpr(it) },
                    (0 until n).map { placeholderFor(it) },
                    Comparison.EQ,
                    quotedTableName(),
                    filePredicate
                )
                // CHAIN uses only the first record of the result: without a cap PostgreSQL ships every row
                // sharing the key (thousands per call for a low-selectivity key). The cap needs an order, or
                // it could return a different duplicate than IBM i: the first record in KEY order (the key
                // fields not given by a partial-key CHAIN, in file order) and, among exact duplicates, the
                // first arrived (RRN). Opt-in per dialect ([SQLDialect.capsChainToOneRow]): the others keep
                // the uncapped statement.
                if (dialect.capsChainToOneRow()) {
                    sql += chainOrderBy(n) + " FETCH FIRST 1 ROWS ONLY"
                }
                return Pair(sql, withSessionParam(lastReadInstruction!!.keys))
            }

            ReadMethod.READ -> {
                checkRead()
                return getReadCoherentSql()
            }

            ReadMethod.READP -> {
                checkPositioning()
                checkRead()
                return getCoherentSql(true)
            }

            else -> {
                //checkPositioning()
                checkReadKeys()
                return getCoherentSql()
            }
        }
    }

    private fun getReadCoherentSql(): Pair<String, List<String>> {
        val columns = outerColumns()
        val tableName = quotedTableName()
        if (lastPositioningInstruction == null) {
            // A plain, unpositioned READ is always the forward/ascending direction (READP, the
            // only backward case, requires positioning first - see checkPositioning()). For an
            // unkeyed (RRN mode) file, order by RRN ascending so arrival-sequence reads stay in
            // insertion order like they did before __RNN replaced the ROW_NUMBER()-numbered
            // derived table (which every query, positioned or not, used to read through); left
            // out when the column is missing (directRrnExpr() is rrnMode-only, hasRrnColumn-blind).
            // A keyed file is read in key order, as on IBM i, then by RRN (arrival order) among
            // duplicates, as positioned reads and CHAIN do: without an ORDER BY PostgreSQL returns
            // the rows in physical order, which an UPDATE changes, and every logical of the same
            // table would come back in the same order. Capped by the dialect page size and resumed
            // like a positioned read (it is a SETLL *LOVAL + READ): with the cap PostgreSQL walks the
            // index of the keys, without it it sorts the whole table even when the program reads
            // only its first records.
            val where = filePredicate?.let { " WHERE $it" }.orEmpty()
            if (rrnMode) {
                val orderBy = directRrnExpr()?.takeIf { hasRrnColumn }?.let { " ORDER BY $it ASC" }.orEmpty()
                return Pair("SELECT $columns FROM $tableName$where$orderBy", withSessionParam(emptyList()))
            }
            val orderBy = (effectiveKeys.indices.map { "\"${effectiveKeys[it]}\" ${keyOrder(it, true)}" } + listOfNotNull("\"$RRN_COLUMN\" ASC".takeIf { hasRrnColumn }))
                .joinToString(prefix = " ORDER BY ", separator = ", ")
            var sql = "SELECT $columns FROM $tableName$where$orderBy"
            dialect.pageSize()?.let {
                sql += " FETCH FIRST $it ROWS ONLY"
                pagedPlainRead = true
            }
            return Pair(sql, withSessionParam(emptyList()))
        }
        return buildDialectPositioningSQL(columns, tableName, lastReadInstruction!!.method.forward)
    }

    private fun getCoherentSql(fullUnion: Boolean = false): Pair<String, List<String>> {
        val replacements = mutableListOf<String>()

        if (lastPositioningInstruction == null) {
            val columns = outerColumns()
            var value = ""
            effectiveKeys.indices.forEach { index ->
                value += keyExpr(index) + " " + Comparison.EQ.symbol + " " + placeholderFor(index) + " AND "
            }
            replacements.addAll(buildReplacements(lastReadInstruction!!.keys))

            return Pair(
                "SELECT $columns FROM ${quotedTableName()} WHERE " +
                    restrictedToSession(value.removeSuffix(" AND ")),
                withSessionParam(replacements)
            )
        } else {
            return buildDialectPositioningSQL(outerColumns(), quotedTableName(), lastReadInstruction!!.method.forward)
        }
    }
}

/** [keyExprs] are already-complete SQL fragments (quoted identifiers or a raw dialect expression -
 *  see [Native2SQL.keyExpr]), not bare column names, so no further quoting happens here.
 *  [placeholders] pairs a bound-parameter placeholder with each [keyExprs] entry at the same
 *  index - see [Native2SQL.placeholderFor]. */
private fun getSQL(
    columns: String,
    keyExprs: List<String>,
    placeholders: List<String>,
    comparison: Comparison,
    fromClause: String,
    sessionPredicate: String? = null
): String {

    val keyConditions = keyExprs.mapIndexed { index, keyExpr ->
        "$keyExpr ${if (index < keyExprs.size - 1) Comparison.EQ.symbol else comparison.symbol} ${placeholders[index]}"
    }
    // the session predicate comes first, so its value is the first bound parameter (see Native2SQL.withSessionParam)
    val conditions = (listOfNotNull(sessionPredicate) + keyConditions).joinToString(" AND ")

    return "SELECT $columns FROM $fromClause WHERE $conditions"
}


fun main() {
    var fields = listOf(Field("Regione", ""), Field("Provincia", ""), Field("Comune", ""))
    var fieldsKeys = listOf("Regione", "Provincia", "Comune")
    var metadata = FileMetadata("test", "rld_comuni", fields, fieldsKeys)
    val adapter = Native2SQL(metadata).apply {
        setPositioning(PositioningMethod.SETLL, listOf("Lombardia", "Brescia", "Erbusco"))
        setRead(ReadMethod.READE, listOf("Lombardia", "Brescia", "Erbusco"))
    }
    adapter.getSQLStatement().let {
        println(it.first)
        println(it.second)
    }
}
