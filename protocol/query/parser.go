package query

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/maxpert/marmot/protocol/query/transform"
	"vitess.io/vitess/go/vt/sqlparser"
)

var (
	savepointPattern        = regexp.MustCompile(`(?i)^\s*SAVEPOINT\s+`)
	releaseSavepointPattern = regexp.MustCompile(`(?i)^\s*RELEASE\s+SAVEPOINT\s+`)
	setTransactionPattern   = regexp.MustCompile(`(?i)^\s*SET\s+TRANSACTION\s+`)

	xaStartPattern    = regexp.MustCompile(`(?i)^\s*XA\s+START\s+`)
	xaEndPattern      = regexp.MustCompile(`(?i)^\s*XA\s+END\s+`)
	xaPreparePattern  = regexp.MustCompile(`(?i)^\s*XA\s+PREPARE\s+`)
	xaCommitPattern   = regexp.MustCompile(`(?i)^\s*XA\s+COMMIT\s+`)
	xaRollbackPattern = regexp.MustCompile(`(?i)^\s*XA\s+ROLLBACK\s+`)
	xaRecoverPattern  = regexp.MustCompile(`(?i)^\s*XA\s+RECOVER`)

	lockInstancePattern   = regexp.MustCompile(`(?i)^\s*LOCK\s+INSTANCE\s+FOR\s+BACKUP`)
	unlockInstancePattern = regexp.MustCompile(`(?i)^\s*UNLOCK\s+INSTANCE`)

	installPluginPattern      = regexp.MustCompile(`(?i)^\s*INSTALL\s+PLUGIN\s+`)
	uninstallPluginPattern    = regexp.MustCompile(`(?i)^\s*UNINSTALL\s+PLUGIN\s+`)
	installComponentPattern   = regexp.MustCompile(`(?i)^\s*INSTALL\s+COMPONENT\s+`)
	uninstallComponentPattern = regexp.MustCompile(`(?i)^\s*UNINSTALL\s+COMPONENT\s+`)

	loadXMLPattern = regexp.MustCompile(`(?i)^\s*LOAD\s+XML\s+`)

	insertDelayedPattern = regexp.MustCompile(`(?i)^\s*INSERT\s+(DELAYED|LOW_PRIORITY|HIGH_PRIORITY)\s+`)
	insertOrPattern      = regexp.MustCompile(`(?i)^\s*INSERT\s+OR\s+(IGNORE|REPLACE)\s+INTO\s+`)

	// DDL patterns Vitess cannot parse
	dropIndexPattern = regexp.MustCompile(`(?i)^\s*DROP\s+INDEX\s+`)
	// dropIndexIdent matches a MySQL identifier as either backtick-quoted (any character
	// except a backtick, with `` as an escaped literal backtick - MySQL's own identifier
	// quoting rule, e.g. `unique-user-email` or `has space`) or, unquoted, the strict
	// [A-Za-z_][A-Za-z0-9_]* charset. This mirrors what AlterTableConstraintRule accepts
	// for the equivalent ADD CONSTRAINT/ADD INDEX identifiers on the CREATE side.
	dropIndexIdent = "(?:`(?:[^`]|``)*`|[A-Za-z_][A-Za-z0-9_]*)"
	// dropIndexExtractPattern pulls the IF EXISTS flag and index name out of MySQL's
	// "DROP INDEX [IF EXISTS] name ON table" - SQLite has no ON clause, so it must be
	// stripped rather than forwarded as-is (SQLite's DROP INDEX rejects it outright).
	// Group 1: "IF EXISTS " if present. Group 2: backtick-quoted name body (raw, with
	// doubled backticks still escaped). Group 3: unquoted name. Exactly one of 2/3 matches.
	dropIndexExtractPattern = regexp.MustCompile(`(?i)^\s*DROP\s+INDEX\s+(IF\s+EXISTS\s+)?` +
		"(?:`((?:[^`]|``)*)`|([A-Za-z_][A-Za-z0-9_]*))" +
		`\s+ON\s+` + dropIndexIdent)

	// Vector index DDL patterns (sqlite-vec extension, not parsed by Vitess)
	createVectorIndexPattern = regexp.MustCompile(`(?i)^\s*CREATE\s+VECTOR\s+INDEX\s+`)
	dropVectorIndexPattern   = regexp.MustCompile(`(?i)^\s*DROP\s+VECTOR\s+INDEX\s+`)

	// Extraction patterns for vector index metadata
	vecIdent                = "`?([A-Za-z_][A-Za-z0-9_]*)`?"
	vecCreateExtractPattern = regexp.MustCompile(`(?i)CREATE\s+VECTOR\s+INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?` + vecIdent + `\s+ON\s+` + vecIdent + `\s*\(\s*` + vecIdent + `\s*\)`)
	vecDropExtractPattern   = regexp.MustCompile(`(?i)DROP\s+VECTOR\s+INDEX\s+(?:IF\s+EXISTS\s+)?` + vecIdent + `(?:\s+ON\s+` + vecIdent + `)?`)
	vecWithPattern          = regexp.MustCompile(`(?i)WITH\s*\(([^)]+)\)`)
)

type VitessParser struct {
	parser *sqlparser.Parser
}

func NewVitessParser() (*VitessParser, error) {
	p, err := sqlparser.New(sqlparser.Options{})
	if err != nil {
		return nil, err
	}
	return &VitessParser{parser: p}, nil
}

func (p *VitessParser) Parse(ctx *QueryContext) error {
	if ctx.MySQLState == nil {
		return fmt.Errorf("VitessParser.Parse requires MySQL dialect context")
	}

	classifyByPattern(ctx)

	// If the pattern classifier marked this statement as Vitess-incompatible, skip Vitess.
	if ctx.MySQLState.SkipVitess {
		return nil
	}

	stmt, err := p.parser.Parse(ctx.Input.SQL)
	if err != nil {
		return err
	}

	// Vitess's DDL fallback path returns a syntax error alongside a partially-parsed
	// AST (SetFullyParsed(false)) instead of failing outright - see vitess sqlparser.Parse2.
	// Forwarding that AST would silently truncate the statement (e.g. an unparseable
	// "ALTER TABLE t ADD CONSTRAINT ..." degrading to "ALTER TABLE t"), which then fails
	// downstream with a confusing SQLite error instead of a clean MySQL syntax error.
	// Treat it as a parse failure so the caller returns a proper error to the client.
	if ddl, ok := stmt.(sqlparser.DDLStatement); ok && !ddl.IsFullyParsed() {
		return fmt.Errorf("syntax error in DDL statement: %s", ctx.Input.SQL)
	}
	if dbddl, ok := stmt.(sqlparser.DBDDLStatement); ok && !dbddl.IsFullyParsed() {
		return fmt.Errorf("syntax error in DDL statement: %s", ctx.Input.SQL)
	}

	ctx.MySQLState.AST = stmt
	classifyStatement(ctx, stmt)
	extractMetadata(ctx, stmt)

	return nil
}

func classifyByPattern(ctx *QueryContext) {
	sql := ctx.Input.SQL

	if savepointPattern.MatchString(sql) || releaseSavepointPattern.MatchString(sql) {
		ctx.Output.StatementType = StatementSavepoint
		return
	}

	if setTransactionPattern.MatchString(sql) {
		ctx.Output.StatementType = StatementBegin
		return
	}

	if xaStartPattern.MatchString(sql) || xaEndPattern.MatchString(sql) ||
		xaPreparePattern.MatchString(sql) || xaCommitPattern.MatchString(sql) ||
		xaRollbackPattern.MatchString(sql) || xaRecoverPattern.MatchString(sql) {
		ctx.Output.StatementType = StatementXA
		return
	}

	if lockInstancePattern.MatchString(sql) || unlockInstancePattern.MatchString(sql) {
		ctx.Output.StatementType = StatementLock
		return
	}

	if installPluginPattern.MatchString(sql) || uninstallPluginPattern.MatchString(sql) ||
		installComponentPattern.MatchString(sql) || uninstallComponentPattern.MatchString(sql) {
		ctx.Output.StatementType = StatementAdmin
		return
	}

	if loadXMLPattern.MatchString(sql) {
		ctx.Output.StatementType = StatementLoadData
		return
	}

	if insertDelayedPattern.MatchString(sql) {
		ctx.Output.StatementType = StatementInsert
		return
	}

	if matches := insertOrPattern.FindStringSubmatch(sql); len(matches) > 0 {
		if len(matches) > 1 && strings.ToUpper(matches[1]) == "REPLACE" {
			ctx.Output.StatementType = StatementReplace
		} else {
			ctx.Output.StatementType = StatementInsert
		}
		return
	}

	// Vector index must be checked before plain DROP INDEX (more specific prefix wins).
	// These statements are not understood by Vitess — set SkipVitess to bypass it.
	if createVectorIndexPattern.MatchString(sql) {
		ctx.Output.StatementType = StatementCreateVectorIndex
		ctx.MySQLState.SkipVitess = true
		if m := vecCreateExtractPattern.FindStringSubmatch(sql); len(m) > 3 {
			ctx.MySQLState.VectorIndexName = m[1]
			ctx.MySQLState.TableName = m[2]
			ctx.MySQLState.VectorColumnName = m[3]
		}
		if m := regexp.MustCompile(`(?i)\bDIM\s+(\d+)`).FindStringSubmatch(sql); len(m) > 1 {
			ctx.MySQLState.VectorDim = parseDecimalInt(m[1])
		}
		if m := regexp.MustCompile(`(?i)\bMETRIC\s+(\w+)`).FindStringSubmatch(sql); len(m) > 1 {
			ctx.MySQLState.VectorMetric = strings.ToLower(m[1])
		}
		if wm := vecWithPattern.FindStringSubmatch(sql); len(wm) > 1 {
			parseVectorWithClause(ctx.MySQLState, wm[1])
		}
		return
	}

	if dropVectorIndexPattern.MatchString(sql) {
		ctx.Output.StatementType = StatementDropVectorIndex
		ctx.MySQLState.SkipVitess = true
		if m := vecDropExtractPattern.FindStringSubmatch(sql); len(m) > 1 {
			ctx.MySQLState.VectorIndexName = m[1]
			if len(m) > 2 {
				ctx.MySQLState.TableName = m[2]
			}
		}
		return
	}

	if dropIndexPattern.MatchString(sql) {
		ctx.Output.StatementType = StatementDDL
		ctx.MySQLState.SkipVitess = true
		if idx := dropIndexExtractPattern.FindStringSubmatchIndex(sql); idx != nil {
			ifExists := idx[2] != -1
			var name string
			if idx[4] != -1 {
				// Backtick-quoted: unescape MySQL's doubled-backtick literal-backtick rule.
				name = strings.ReplaceAll(sql[idx[4]:idx[5]], "``", "`")
			} else {
				name = sql[idx[6]:idx[7]]
			}
			ctx.MySQLState.TranspiledSQL = buildDropIndexSQL(name, ifExists)
		}
		return
	}
}

// buildDropIndexSQL generates SQLite's "DROP INDEX [IF EXISTS] "name"" from a MySQL
// "DROP INDEX name ON table" statement. SQLite's DROP INDEX has no ON clause. The name is
// double-quoted (transform.QuoteIdentifier) since MySQL identifiers may contain characters
// (hyphens, spaces, embedded double quotes) that are not valid in an unquoted SQLite identifier.
func buildDropIndexSQL(indexName string, ifExists bool) string {
	var sb strings.Builder
	sb.WriteString("DROP INDEX ")
	if ifExists {
		sb.WriteString("IF EXISTS ")
	}
	sb.WriteString(transform.QuoteIdentifier(indexName))
	return sb.String()
}

func parseVectorWithClause(state *MySQLParseState, clause string) {
	kvPattern := regexp.MustCompile(`(?i)(\w+)\s*=\s*'?([^',)]+)'?`)
	for _, m := range kvPattern.FindAllStringSubmatch(clause, -1) {
		if len(m) < 3 {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(m[1]))
		val := strings.TrimSpace(m[2])
		switch key {
		case "metric":
			state.VectorMetric = strings.ToLower(val)
		case "dim":
			state.VectorDim = parseDecimalInt(val)
		case "col", "column":
			state.VectorColumnName = val
		case "nlist":
			state.VectorNlist = parseDecimalInt(val)
		case "nprobe":
			state.VectorNprobe = parseDecimalInt(val)
		case "max_norm":
			if f, err := strconv.ParseFloat(val, 32); err == nil {
				state.VectorMaxNorm = float32(f)
			}
		}
	}
}

func parseDecimalInt(s string) int {
	n, _ := strconv.Atoi(strings.TrimSpace(s))
	return n
}

func classifyStatement(ctx *QueryContext, stmt sqlparser.Statement) {
	if ctx.Output.StatementType != StatementUnknown {
		return
	}

	switch parsed := stmt.(type) {
	case *sqlparser.Insert:
		if parsed.Action == sqlparser.ReplaceAct {
			ctx.Output.StatementType = StatementReplace
		} else {
			ctx.Output.StatementType = StatementInsert
		}

	case *sqlparser.Update:
		ctx.Output.StatementType = StatementUpdate

	case *sqlparser.Delete:
		ctx.Output.StatementType = StatementDelete

	case *sqlparser.Select:
		ctx.Output.StatementType = StatementSelect
		// Check for system variables (@@var, DATABASE()) - these take priority
		if sysVars := extractSystemVariables(parsed); len(sysVars) > 0 {
			ctx.Output.StatementType = StatementSystemVariable
			ctx.MySQLState.SystemVarNames = sysVars
		} else if vtType := detectVirtualTable(parsed); vtType != VirtualTableUnknown {
			// Check for Marmot virtual tables
			ctx.Output.StatementType = StatementVirtualTable
			ctx.MySQLState.VirtualTableType = vtType
		} else if isTableType := detectInformationSchemaTable(parsed); isTableType != ISTableUnknown {
			// Check for INFORMATION_SCHEMA queries
			ctx.Output.StatementType = StatementInformationSchema
			ctx.MySQLState.ISTableType = isTableType
			ctx.MySQLState.ISFilter = extractInformationSchemaFilter(parsed, newFilterValues(stmt, ctx.BoundParams))
		}

	case *sqlparser.CreateTable:
		ctx.Output.StatementType = StatementDDL

	case *sqlparser.AlterTable:
		ctx.Output.StatementType = StatementDDL

	case *sqlparser.DropTable:
		ctx.Output.StatementType = StatementDDL

	case *sqlparser.CreateDatabase:
		ctx.Output.StatementType = StatementCreateDatabase

	case *sqlparser.DropDatabase:
		ctx.Output.StatementType = StatementDropDatabase

	case *sqlparser.AlterDatabase:
		ctx.Output.StatementType = StatementDDL

	case *sqlparser.RenameTable:
		ctx.Output.StatementType = StatementDDL

	case sqlparser.DDLStatement:
		ctx.Output.StatementType = StatementDDL

	case *sqlparser.Show:
		classifyShowStatement(ctx, parsed)

	case *sqlparser.Use:
		ctx.Output.StatementType = StatementUseDatabase

	case *sqlparser.Begin:
		ctx.Output.StatementType = StatementBegin

	case *sqlparser.Commit:
		ctx.Output.StatementType = StatementCommit

	case *sqlparser.Rollback:
		ctx.Output.StatementType = StatementRollback

	case *sqlparser.Savepoint:
		ctx.Output.StatementType = StatementSavepoint

	case *sqlparser.Set:
		ctx.Output.StatementType = StatementSet

	case *sqlparser.Load:
		ctx.Output.StatementType = StatementLoadData

	case *sqlparser.OtherAdmin:
		ctx.Output.StatementType = StatementAdmin

	case *sqlparser.LockTables:
		ctx.Output.StatementType = StatementLock

	case *sqlparser.UnlockTables:
		ctx.Output.StatementType = StatementLock

	case *sqlparser.ExplainTab:
		// DESCRIBE table, or EXPLAIN table: the same as SHOW COLUMNS FROM table
		ctx.Output.StatementType = StatementShowColumns
		ctx.MySQLState.TableName = parsed.Table.Name.String()
		if parsed.Table.Qualifier.NotEmpty() {
			ctx.Output.Database = parsed.Table.Qualifier.String()
		}

	case *sqlparser.Union:
		// Union queries - check left side for special detection
		// System vars/virtual tables in unions are rare edge cases
		// Default to regular SELECT for unions
		ctx.Output.StatementType = StatementSelect
		// Check if left side is a special query type
		if leftSelect, ok := parsed.Left.(*sqlparser.Select); ok {
			if sysVars := extractSystemVariables(leftSelect); len(sysVars) > 0 {
				ctx.Output.StatementType = StatementSystemVariable
				ctx.MySQLState.SystemVarNames = sysVars
				// Also check right side for additional system vars
				if rightSelect, ok := parsed.Right.(*sqlparser.Select); ok {
					ctx.MySQLState.SystemVarNames = append(ctx.MySQLState.SystemVarNames, extractSystemVariables(rightSelect)...)
				}
			} else if vtType := detectVirtualTable(leftSelect); vtType != VirtualTableUnknown {
				ctx.Output.StatementType = StatementVirtualTable
				ctx.MySQLState.VirtualTableType = vtType
			} else if isTableType := detectInformationSchemaTable(leftSelect); isTableType != ISTableUnknown {
				ctx.Output.StatementType = StatementInformationSchema
				ctx.MySQLState.ISTableType = isTableType
				ctx.MySQLState.ISFilter = extractInformationSchemaFilter(leftSelect, newFilterValues(stmt, ctx.BoundParams))
			}
		}

	default:
		ctx.Output.StatementType = StatementSelect
	}
}

func classifyShowStatement(ctx *QueryContext, parsed *sqlparser.Show) {
	if showBasic, ok := parsed.Internal.(*sqlparser.ShowBasic); ok {
		switch showBasic.Command {
		case sqlparser.Database:
			ctx.Output.StatementType = StatementShowDatabases
		case sqlparser.Table:
			ctx.Output.StatementType = StatementShowTables
			// Extract database name if specified (SHOW TABLES FROM db)
			if showBasic.DbName.NotEmpty() {
				ctx.Output.Database = showBasic.DbName.String()
			}
			// Extract LIKE filter if specified (SHOW TABLES LIKE 'pattern')
			if showBasic.Filter != nil && showBasic.Filter.Like != "" {
				ctx.MySQLState.ShowFilter = showBasic.Filter.Like
			}
		case sqlparser.Column:
			ctx.Output.StatementType = StatementShowColumns
			// Extract table name for SHOW COLUMNS FROM table
			if !showBasic.Tbl.IsEmpty() {
				ctx.MySQLState.TableName = showBasic.Tbl.Name.String()
				if showBasic.Tbl.Qualifier.NotEmpty() {
					ctx.Output.Database = showBasic.Tbl.Qualifier.String()
				}
			}
		case sqlparser.Index:
			ctx.Output.StatementType = StatementShowIndexes
			// Extract table name for SHOW INDEX FROM table
			if !showBasic.Tbl.IsEmpty() {
				ctx.MySQLState.TableName = showBasic.Tbl.Name.String()
				if showBasic.Tbl.Qualifier.NotEmpty() {
					ctx.Output.Database = showBasic.Tbl.Qualifier.String()
				}
			}
		case sqlparser.TableStatus:
			ctx.Output.StatementType = StatementShowTableStatus
			// Extract database name if specified
			if showBasic.DbName.NotEmpty() {
				ctx.Output.Database = showBasic.DbName.String()
			}
			// Extract table name from LIKE filter if present
			if showBasic.Filter != nil && showBasic.Filter.Like != "" {
				ctx.MySQLState.TableName = showBasic.Filter.Like
			}
		case sqlparser.Engines:
			ctx.Output.StatementType = StatementShowEngines
		default:
			ctx.Output.StatementType = StatementSelect
		}
	} else if _, ok := parsed.Internal.(*sqlparser.ShowCreate); ok {
		ctx.Output.StatementType = StatementShowCreateTable
		// Table name extraction for SHOW CREATE TABLE is handled separately
		// via extractMetadata since ShowCreate has different structure
	} else {
		ctx.Output.StatementType = StatementSelect
	}
}

// extractSystemVariables finds @@variable references and DATABASE() calls in SELECT
func extractSystemVariables(sel *sqlparser.Select) []string {
	var vars []string
	if sel.SelectExprs == nil {
		return vars
	}
	for _, expr := range sel.SelectExprs.Exprs {
		switch e := expr.(type) {
		case *sqlparser.AliasedExpr:
			vars = append(vars, extractVarsFromExpr(e.Expr)...)
		}
	}
	return vars
}

// extractVarsFromExpr recursively finds system variables in an expression
func extractVarsFromExpr(expr sqlparser.Expr) []string {
	var vars []string
	switch e := expr.(type) {
	case *sqlparser.Variable:
		// @@global.version, @@session.sql_mode, @@version
		vars = append(vars, strings.ToUpper(e.Name.String()))
	case *sqlparser.FuncExpr:
		// DATABASE(), VERSION(), USER(), etc.
		funcName := strings.ToUpper(e.Name.String())
		if funcName == "DATABASE" || funcName == "SCHEMA" ||
			funcName == "VERSION" || funcName == "USER" ||
			funcName == "CURRENT_USER" || funcName == "SESSION_USER" ||
			funcName == "SYSTEM_USER" || funcName == "CONNECTION_ID" ||
			funcName == "FOUND_ROWS" || funcName == "LAST_INSERT_ID" {
			vars = append(vars, funcName+"()")
		}
	case *sqlparser.BinaryExpr:
		vars = append(vars, extractVarsFromExpr(e.Left)...)
		vars = append(vars, extractVarsFromExpr(e.Right)...)
	case *sqlparser.CaseExpr:
		if e.Expr != nil {
			vars = append(vars, extractVarsFromExpr(e.Expr)...)
		}
		for _, when := range e.Whens {
			vars = append(vars, extractVarsFromExpr(when.Cond)...)
			vars = append(vars, extractVarsFromExpr(when.Val)...)
		}
		if e.Else != nil {
			vars = append(vars, extractVarsFromExpr(e.Else)...)
		}
	}
	return vars
}

// detectVirtualTable checks if query references Marmot virtual tables
func detectVirtualTable(sel *sqlparser.Select) VirtualTableType {
	for _, tableExpr := range sel.From {
		if aliased, ok := tableExpr.(*sqlparser.AliasedTableExpr); ok {
			if tableName, ok := aliased.Expr.(sqlparser.TableName); ok {
				name := strings.ToUpper(tableName.Name.String())
				qualifier := ""
				if tableName.Qualifier.NotEmpty() {
					qualifier = strings.ToUpper(tableName.Qualifier.String())
				}
				// MARMOT_CLUSTER_NODES or MARMOT.CLUSTER_NODES
				if name == "MARMOT_CLUSTER_NODES" ||
					(qualifier == "MARMOT" && name == "CLUSTER_NODES") {
					return VirtualTableClusterNodes
				}
			}
		}
	}
	return VirtualTableUnknown
}

// detectInformationSchemaTable detects which INFORMATION_SCHEMA table is being queried
func detectInformationSchemaTable(sel *sqlparser.Select) InformationSchemaTableType {
	for _, tableExpr := range sel.From {
		if aliased, ok := tableExpr.(*sqlparser.AliasedTableExpr); ok {
			if tableName, ok := aliased.Expr.(sqlparser.TableName); ok {
				if tableName.Qualifier.NotEmpty() {
					qualifier := strings.ToUpper(tableName.Qualifier.String())
					if qualifier == "INFORMATION_SCHEMA" {
						name := strings.ToUpper(tableName.Name.String())
						switch name {
						case "TABLES":
							return ISTableTables
						case "COLUMNS":
							return ISTableColumns
						case "SCHEMATA":
							return ISTableSchemata
						case "STATISTICS":
							return ISTableStatistics
						}
					}
				}
			}
		}
	}
	return ISTableUnknown
}

// filterValues resolves the value an INFORMATION_SCHEMA filter compares a
// column with: a literal, or a prepared statement's bound value, found by its
// placeholder's position in the whole statement.
type filterValues struct {
	bound []interface{}
	args  map[*sqlparser.Argument]int
}

// newFilterValues numbers stmt's placeholders only when values are bound; a
// text query has none to resolve.
func newFilterValues(stmt sqlparser.Statement, bound []interface{}) filterValues {
	if len(bound) == 0 {
		return filterValues{}
	}
	return filterValues{bound: bound, args: transform.ArgumentPositions(stmt)}
}

// value returns expr's string value, or "" when it is neither a string
// literal nor a placeholder bound to text.
func (v filterValues) value(expr sqlparser.Expr) string {
	switch e := expr.(type) {
	case *sqlparser.Literal:
		// Remove surrounding quotes
		val := e.Val
		if len(val) >= 2 && (val[0] == '\'' || val[0] == '"') {
			return val[1 : len(val)-1]
		}
		return val
	case *sqlparser.Argument:
		pos, ok := v.args[e]
		if !ok || pos >= len(v.bound) {
			return ""
		}
		switch b := v.bound[pos].(type) {
		case string:
			return b
		case []byte:
			return string(b)
		}
	}
	return ""
}

// extractInformationSchemaFilter extracts WHERE clause filter values from INFORMATION_SCHEMA queries
func extractInformationSchemaFilter(sel *sqlparser.Select, values filterValues) InformationSchemaFilter {
	filter := InformationSchemaFilter{}
	if sel.Where == nil {
		return filter
	}
	extractFiltersFromExpr(sel.Where.Expr, values, &filter)
	return filter
}

// extractFiltersFromExpr recursively walks WHERE expression to find equality comparisons
func extractFiltersFromExpr(expr sqlparser.Expr, values filterValues, filter *InformationSchemaFilter) {
	switch e := expr.(type) {
	case *sqlparser.AndExpr:
		extractFiltersFromExpr(e.Left, values, filter)
		extractFiltersFromExpr(e.Right, values, filter)
	case *sqlparser.OrExpr:
		// For OR expressions, we can't reliably extract filters
		// but we still walk both sides in case there's an AND somewhere
		extractFiltersFromExpr(e.Left, values, filter)
		extractFiltersFromExpr(e.Right, values, filter)
	case *sqlparser.ComparisonExpr:
		if e.Operator == sqlparser.EqualOp {
			extractEqualityFilter(e, values, filter)
		}
	}
}

// extractEqualityFilter extracts column = 'value' and column = ? patterns
func extractEqualityFilter(cmp *sqlparser.ComparisonExpr, values filterValues, filter *InformationSchemaFilter) {
	// Get column name (could be on left or right side)
	var colName string
	var value string

	if col, ok := cmp.Left.(*sqlparser.ColName); ok {
		colName = strings.ToUpper(col.Name.String())
		value = values.value(cmp.Right)
	} else if col, ok := cmp.Right.(*sqlparser.ColName); ok {
		colName = strings.ToUpper(col.Name.String())
		value = values.value(cmp.Left)
	}

	if value == "" {
		return
	}

	switch colName {
	case "TABLE_SCHEMA", "SCHEMA_NAME":
		filter.SchemaName = value
	case "TABLE_NAME":
		filter.TableName = value
	case "COLUMN_NAME":
		filter.ColumnName = value
	}
}

func extractMetadata(ctx *QueryContext, stmt sqlparser.Statement) {
	switch parsed := stmt.(type) {
	case *sqlparser.Insert:
		if parsed.Table != nil {
			if tn, ok := parsed.Table.Expr.(sqlparser.TableName); ok {
				ctx.MySQLState.TableName = tn.Name.String()
				if tn.Qualifier.NotEmpty() {
					ctx.Output.Database = tn.Qualifier.String()
				}
			}
		}

	case *sqlparser.Update:
		if len(parsed.TableExprs) > 0 {
			if aliased, ok := parsed.TableExprs[0].(*sqlparser.AliasedTableExpr); ok {
				if tn, ok := aliased.Expr.(sqlparser.TableName); ok {
					ctx.MySQLState.TableName = tn.Name.String()
					if tn.Qualifier.NotEmpty() {
						ctx.Output.Database = tn.Qualifier.String()
					}
				}
			}
		}

	case *sqlparser.Delete:
		if len(parsed.TableExprs) > 0 {
			if aliased, ok := parsed.TableExprs[0].(*sqlparser.AliasedTableExpr); ok {
				if tn, ok := aliased.Expr.(sqlparser.TableName); ok {
					ctx.MySQLState.TableName = tn.Name.String()
					if tn.Qualifier.NotEmpty() {
						ctx.Output.Database = tn.Qualifier.String()
					}
				}
			}
		}

	case *sqlparser.Select:
		if len(parsed.From) > 0 {
			db, _ := extractDatabaseFromTableExpr(parsed.From[0])
			if db != "" {
				ctx.Output.Database = db
			}
		}

	case *sqlparser.CreateTable:
		ctx.MySQLState.TableName = parsed.Table.Name.String()
		if parsed.Table.Qualifier.NotEmpty() {
			ctx.Output.Database = parsed.Table.Qualifier.String()
		}

	case *sqlparser.AlterTable:
		ctx.MySQLState.TableName = parsed.Table.Name.String()
		if parsed.Table.Qualifier.NotEmpty() {
			ctx.Output.Database = parsed.Table.Qualifier.String()
		}

	case *sqlparser.DropTable:
		if len(parsed.FromTables) > 0 {
			ctx.MySQLState.TableName = parsed.FromTables[0].Name.String()
			if parsed.FromTables[0].Qualifier.NotEmpty() {
				ctx.Output.Database = parsed.FromTables[0].Qualifier.String()
			}
		}

	case *sqlparser.CreateDatabase:
		ctx.Output.Database = parsed.DBName.String()

	case *sqlparser.DropDatabase:
		ctx.Output.Database = parsed.DBName.String()

	case *sqlparser.AlterDatabase:
		ctx.Output.Database = parsed.DBName.String()

	case *sqlparser.RenameTable:
		if len(parsed.TablePairs) > 0 {
			ctx.MySQLState.TableName = parsed.TablePairs[0].FromTable.Name.String()
			if parsed.TablePairs[0].FromTable.Qualifier.NotEmpty() {
				ctx.Output.Database = parsed.TablePairs[0].FromTable.Qualifier.String()
			}
		}

	case sqlparser.DDLStatement:
		table := parsed.GetTable()
		if !table.IsEmpty() {
			ctx.MySQLState.TableName = table.Name.String()
			if table.Qualifier.NotEmpty() {
				ctx.Output.Database = table.Qualifier.String()
			}
		}

	case *sqlparser.Show:
		extractShowMetadata(ctx, parsed)

	case *sqlparser.Use:
		ctx.Output.Database = parsed.DBName.String()
	}
}

func extractShowMetadata(ctx *QueryContext, parsed *sqlparser.Show) {
	if showBasic, ok := parsed.Internal.(*sqlparser.ShowBasic); ok {
		if showBasic.DbName.NotEmpty() {
			ctx.Output.Database = showBasic.DbName.String()
		}
		if !showBasic.Tbl.IsEmpty() {
			ctx.MySQLState.TableName = showBasic.Tbl.Name.String()
			if showBasic.Tbl.Qualifier.NotEmpty() {
				ctx.Output.Database = showBasic.Tbl.Qualifier.String()
			}
		}
	} else if showCreate, ok := parsed.Internal.(*sqlparser.ShowCreate); ok {
		if !showCreate.Op.IsEmpty() {
			ctx.MySQLState.TableName = showCreate.Op.Name.String()
			if showCreate.Op.Qualifier.NotEmpty() {
				ctx.Output.Database = showCreate.Op.Qualifier.String()
			}
		}
	}
}

func extractDatabaseFromTableExpr(expr sqlparser.TableExpr) (database string, table string) {
	switch e := expr.(type) {
	case *sqlparser.AliasedTableExpr:
		if tn, ok := e.Expr.(sqlparser.TableName); ok {
			table = tn.Name.String()
			if tn.Qualifier.NotEmpty() {
				database = tn.Qualifier.String()
			}
		}
	case *sqlparser.JoinTableExpr:
		database, table = extractDatabaseFromTableExpr(e.LeftExpr)
		if database == "" {
			rightDB, rightTable := extractDatabaseFromTableExpr(e.RightExpr)
			if rightDB != "" {
				database = rightDB
				if table == "" {
					table = rightTable
				}
			}
		}
	case *sqlparser.ParenTableExpr:
		for _, t := range e.Exprs {
			db, tbl := extractDatabaseFromTableExpr(t)
			if db != "" {
				return db, tbl
			}
		}
	}
	return database, table
}
