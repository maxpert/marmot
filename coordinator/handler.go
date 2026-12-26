package coordinator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/marmot/cfg"
	"github.com/maxpert/marmot/common"
	"github.com/maxpert/marmot/hlc"
	"github.com/maxpert/marmot/id"
	"github.com/maxpert/marmot/modules/vecindex"
	"github.com/maxpert/marmot/protocol"
	"github.com/maxpert/marmot/protocol/determinism"
	"github.com/maxpert/marmot/protocol/handlers"
	"github.com/maxpert/marmot/protocol/mysqlcode"
	"github.com/maxpert/marmot/protocol/query/rules"
	"github.com/maxpert/marmot/protocol/query/transform"
	"github.com/maxpert/marmot/telemetry"
	"github.com/rs/zerolog/log"
)

// VectorIndexManagerProvider manages vector index lifecycle.
// Defined here to avoid an import cycle with the db package.
type VectorIndexManagerProvider interface {
	ResolveCreateIndexMeta(ctx context.Context, meta common.VectorIndexMeta) (common.VectorIndexMeta, error)
	CreateIndex(ctx context.Context, meta common.VectorIndexMeta) error
	DropIndex(ctx context.Context, indexName, database string) error
	ReindexIndex(ctx context.Context, indexName, database string) error

	// GetIndexByColumn and EstimatedRowCount are consumed by the vector-query
	// rewriter (coordinator/vec_rewrite.go) via VectorIndexLookup.
	GetIndexByColumn(database, table, column string) (*common.VectorIndexMeta, bool)
	EstimatedRowCount(database, table string) int64
}

// DatabaseManager interface to avoid import cycles
type DatabaseManager interface {
	ListDatabases() []string
	DatabaseExists(name string) bool
	CreateDatabase(name string) error
	DropDatabase(name string) error
	GetDatabaseConnection(name string) (*sql.DB, error)
	// GetDatabaseReadConnection returns the read-only connection pool for a database.
	// Reads should use this; writes must use GetDatabaseConnection (single-writer).
	GetDatabaseReadConnection(name string) (*sql.DB, error)
	// GetReplicatedDatabase returns the ReplicatedDatabase for executing with hooks
	GetReplicatedDatabase(name string) (ReplicatedDatabaseProvider, error)
	// GetAutoIncrementColumn returns the auto-increment column name for a table.
	// Uses cached schema - does NOT query SQLite PRAGMA.
	GetAutoIncrementColumn(database, table string) (string, error)
	// GetTranspilerSchema returns schema information for transpiler conflict resolution.
	// Uses cached schema - does NOT query SQLite PRAGMA.
	GetTranspilerSchema(database, table string) (*transform.SchemaInfo, error)
	// GetVectorIndexManager returns the vector index manager (may be nil).
	GetVectorIndexManager() VectorIndexManagerProvider
	// RegistryKeyGeneration reports database name's current registry
	// generation and whether it is presently live (as opposed to tombstoned
	// by a DROP, or never created). handleMutation uses it to stamp a
	// CREATE/DROP DATABASE statement's Statement.DatabaseGeneration, which
	// fences a stale coordinator at PREPARE (see
	// db.DatabaseManager.ApplyDatabaseOp). It
	// is db.DatabaseManager.RegistryKey with the same information carried as
	// two primitives, to avoid an import cycle with package db.
	RegistryKeyGeneration(name string) (generation uint64, live bool, err error)
}

// ReplicatedDatabaseProvider provides access to replicated database operations
type ReplicatedDatabaseProvider interface {
	// ExecuteLocalWithHooks executes ONE autocommit statement with CDC capture.
	// It takes a single request, not a slice: the insert id it reports is the
	// statement's own, and a batch would silently report the first statement's.
	ExecuteLocalWithHooks(ctx context.Context, txnID uint64, req ExecutionRequest) (PendingExecution, error)
	GetSchemaCache() interface{} // Returns *SchemaCache (using interface{} to avoid import cycle)
	// DescribeResultColumns reports the columns a query returns without running it.
	DescribeResultColumns(ctx context.Context, query string) ([]common.ResultColumn, error)
	// BeginPinnedSession starts a PinnedSession for eager DML execution inside
	// an explicit transaction (see PinnedSession doc). ctx governs the pinned
	// SQLite transaction's entire lifetime: the caller must not cancel it
	// until after calling Release, matching ExecuteLocalWithHooks's existing
	// cancelHookCtx convention.
	BeginPinnedSession(ctx context.Context, txnID uint64) (PinnedSession, error)
}

// ExecutionRequest for local-only execution - never replicated
type ExecutionRequest struct {
	SQL    string
	Params []interface{}
}

// PendingExecution represents a locally executed transaction waiting for quorum
type PendingExecution interface {
	GetTotalRowCount() int64
	// GetLastInsertId returns the OK packet's insert id: the FIRST
	// AUTO_INCREMENT value the statement generated, 0 when it generated none.
	// The name mirrors MySQL's OK-packet field, not SQLite's last-rowid.
	GetLastInsertId() int64
	GetCDCEntries() []common.CDCEntry
	Commit() error
	Rollback() error
}

// SchemaVersionManager interface to avoid import cycles
type SchemaVersionManager interface {
	GetSchemaVersion(database string) (uint64, error)
	GetAllSchemaVersions() (map[string]uint64, error)
}

// NodeRegistry interface to avoid import cycles
type NodeRegistry interface {
	UpdateSchemaVersions(versions map[string]uint64)
	CountAlive() int
	GetAll() []any // Returns slice of node states (avoids import cycle)
	IsLeaving(nodeID uint64) bool
	GetLocalNodeID() uint64
	// LegacyLogProtocolMembers returns the ids of current members (self
	// included) running an older release that does not serve the commit-log
	// pull protocol, sorted ascending; empty means every member serves it.
	// See grpc.NodeRegistry's method of the same name.
	LegacyLogProtocolMembers() []uint64
}

// NodeState represents cluster node state
type NodeState struct {
	NodeId      uint64
	Address     string
	Status      NodeStatus
	Incarnation uint64
}

// getWriteTimeout returns the configured write timeout or the default (300s)
func getWriteTimeout() time.Duration {
	if cfg.Config != nil && cfg.Config.Replication.WriteTimeoutMS > 0 {
		return time.Duration(cfg.Config.Replication.WriteTimeoutMS) * time.Millisecond
	}
	return 300 * time.Second
}

// getDDLValidationTimeout returns the configured DDL PREPARE validation
// timeout, or the default (60s). PREPARE for a DDL statement executes the
// real statement in a rolled-back transaction so a participant can promise a
// valid COMMIT, which can take far longer than a DML write - so it is bounded
// separately from write_timeout_ms, not by it.
func getDDLValidationTimeout() time.Duration {
	if cfg.Config != nil && cfg.Config.Replication.DDLValidationTimeoutMS > 0 {
		return time.Duration(cfg.Config.Replication.DDLValidationTimeoutMS) * time.Millisecond
	}
	return 60 * time.Second
}

// pinnedSessionTimeout bounds how long a pinned eager-execution SQLite
// transaction's context stays alive - reuses the existing hook-execution lock
// wait timeout (same knob ExecuteLocalWithHooks's autocommit path already
// uses for hookDB sessions), applied here for its naturally longer eager
// duration instead of a new speculative config value.
func pinnedSessionTimeout() time.Duration {
	return lockWaitTimeout()
}

// lockWaitTimeout returns transaction.lock_wait_timeout_seconds, or MySQL's
// innodb_lock_wait_timeout default (50s).
func lockWaitTimeout() time.Duration {
	if cfg.Config != nil && cfg.Config.Transaction.LockWaitTimeoutSeconds > 0 {
		return time.Duration(cfg.Config.Transaction.LockWaitTimeoutSeconds) * time.Second
	}
	return 50 * time.Second
}

// writeTimeoutForStatements returns the deadline budget WriteTransaction needs
// for this transaction: the DDL validation timeout if it carries any DDL
// statement (PREPARE will execute-and-rollback the real statement for each
// one), otherwise the regular write timeout.
func writeTimeoutForStatements(stmts []protocol.Statement) time.Duration {
	if txnHasDDL(stmts) {
		return getDDLValidationTimeout()
	}
	return getWriteTimeout()
}

// NodeStatus enum
type NodeStatus int32

const (
	NodeStatus_JOINING NodeStatus = 0
	NodeStatus_ALIVE   NodeStatus = 1
	NodeStatus_SUSPECT NodeStatus = 2
	NodeStatus_DEAD    NodeStatus = 3
)

func (s NodeStatus) String() string {
	switch s {
	case NodeStatus_JOINING:
		return "JOINING"
	case NodeStatus_ALIVE:
		return "ALIVE"
	case NodeStatus_SUSPECT:
		return "SUSPECT"
	case NodeStatus_DEAD:
		return "DEAD"
	default:
		return "UNKNOWN"
	}
}

// PublisherRegistry interface to avoid import cycle
type PublisherRegistry interface {
	AppendCDC(txnID uint64, database string, entries []common.CDCEntry, commitTSNanos int64, nodeID uint64) error
}

// CoordinatorHandler implements protocol.ConnectionHandler
// It routes queries to the appropriate coordinator (Read or Write)
type CoordinatorHandler struct {
	nodeID           uint64
	writeCoord       *WriteCoordinator
	readCoord        *ReadCoordinator
	clock            *hlc.Clock
	dbManager        DatabaseManager
	ddlLockMgr       *DDLLockManager
	schemaVersionMgr SchemaVersionManager
	nodeRegistry     NodeRegistry
	metadata         *handlers.MetadataHandler
	// narrowIDs mints ids for AUTO_INCREMENT columns declared narrower than
	// BIGINT, from ranges this node claims through writeCoord. Nil when the
	// handler has no write coordinator to claim through.
	narrowIDs *id.RangeAllocator
	// narrowIDsFailFast shares narrowIDs' ranges but never waits out a vote
	// hold; statements inside a transaction that pinned a writer use it.
	narrowIDsFailFast  *id.RangeAllocator
	recentTxnIDs       sync.Map // txn_id -> conn_id for duplicate detection
	publisherRegistry  PublisherRegistry
	publisherMu        sync.RWMutex
	draining           atomic.Bool
	vecGoRankTemplates sync.Map

	// pinnedTxns tracks the pinned eager-execution SQLite transactions for
	// each connection's currently open explicit transaction (see
	// pinned_txn.go). Keyed by ConnectionSession.ConnID; a connection has at
	// most one open explicit transaction at a time, so ConnID alone is a
	// sufficient key. Entries are created lazily on the first DML inside a
	// transaction and always removed via takePinnedState at COMMIT, ROLLBACK,
	// or CloseSession.
	pinnedTxns sync.Map

	// vecEngine is the VectorUDFProvider used by the vector-query rewriter
	// (see coordinator/vec_rewrite.go). It is set once at startup via
	// SetVectorEngine. Nil disables the rewrite hook (handler falls through
	// to normal execution for any vec_match query).
	vecEngine atomic.Pointer[vecindex.VectorUDFProvider]
}

// NewCoordinatorHandler creates a new handler
func NewCoordinatorHandler(nodeID uint64, writeCoord *WriteCoordinator, readCoord *ReadCoordinator, clock *hlc.Clock, dbManager DatabaseManager, ddlLockMgr *DDLLockManager, schemaVersionMgr SchemaVersionManager, nodeRegistry NodeRegistry) *CoordinatorHandler {
	// The narrow allocator claims through this handler's own write
	// coordinator, so it is built here, beside it, rather than in the shared
	// query pipeline. A claim gets the bound of any other write plus the lock
	// wait: a claim on a node whose votes are held waits for their release up
	// to the lock wait (ClaimRange), and then still needs its own rounds.
	var narrowIDs, narrowIDsFailFast *id.RangeAllocator
	if writeCoord != nil {
		narrowIDs = id.NewRangeAllocator(writeCoord, getWriteTimeout()+lockWaitTimeout())
		narrowIDsFailFast = narrowIDs.Through(writeCoord.FailFastClaimer())
	}
	return &CoordinatorHandler{
		narrowIDs:         narrowIDs,
		narrowIDsFailFast: narrowIDsFailFast,
		nodeID:            nodeID,
		writeCoord:        writeCoord,
		readCoord:         readCoord,
		clock:             clock,
		dbManager:         dbManager,
		ddlLockMgr:        ddlLockMgr,
		schemaVersionMgr:  schemaVersionMgr,
		nodeRegistry:      nodeRegistry,
		metadata:          handlers.NewMetadataHandler(dbManager, SystemDatabaseName),
	}
}

// narrowAllocator returns the narrow allocator for a statement on session as
// the interface the parser takes, keeping a nil allocator a nil interface.
// A session whose explicit transaction has pinned a SQLite writer gets the
// fail-fast one (WriteCoordinator.FailFastClaimer): it must not wait for a
// vote release while holding a writer the release can depend on.
func (h *CoordinatorHandler) narrowAllocator(session *protocol.ConnectionSession) rules.NarrowAllocator {
	if h.narrowIDs == nil {
		return nil
	}
	if pinned := h.lookupPinnedState(session.ConnID); pinned != nil && !pinned.isEmpty() {
		return h.narrowIDsFailFast
	}
	return h.narrowIDs
}

// TableIncarnationEnded discards this node's in-memory id range for a table
// whose incarnation a DDL statement ended (db.AutoIncIncarnationListener).
func (h *CoordinatorHandler) TableIncarnationEnded(database, table string) {
	if h.narrowIDs != nil {
		h.narrowIDs.Forget(database, table)
	}
}

// DatabaseIncarnationEnded discards this node's in-memory id ranges for every
// table of a dropped database (db.AutoIncIncarnationListener).
func (h *CoordinatorHandler) DatabaseIncarnationEnded(database string) {
	if h.narrowIDs != nil {
		h.narrowIDs.ForgetDatabase(database)
	}
}

// SetDraining marks the handler as draining (node is leaving the cluster).
// When draining, new write queries are rejected with ER_SERVER_SHUTDOWN (1053).
func (h *CoordinatorHandler) SetDraining(d bool) {
	h.draining.Store(d)
}

// IsDraining reports whether the handler is currently rejecting new writes.
func (h *CoordinatorHandler) IsDraining() bool {
	return h.draining.Load()
}

// SetVectorEngine installs the VectorUDFProvider consumed by the vector-query
// rewriter. Safe to call at any time; must be non-nil for vec_match rewrites
// to activate. A nil argument clears the engine.
func (h *CoordinatorHandler) SetVectorEngine(p vecindex.VectorUDFProvider) {
	if p == nil {
		h.vecEngine.Store(nil)
		return
	}
	h.vecEngine.Store(&p)
}

func (h *CoordinatorHandler) loadVectorEngine() vecindex.VectorUDFProvider {
	if p := h.vecEngine.Load(); p != nil {
		return *p
	}
	return nil
}

// SetPublisherRegistry sets the CDC publisher registry
func (h *CoordinatorHandler) SetPublisherRegistry(registry PublisherRegistry) {
	h.publisherMu.Lock()
	defer h.publisherMu.Unlock()
	h.publisherRegistry = registry
}

// HandleQuery processes a SQL query
func (h *CoordinatorHandler) HandleQuery(session *protocol.ConnectionSession, sql string, params []interface{}) (*protocol.ResultSet, error) {
	log.Debug().
		Uint64("conn_id", session.ConnID).
		Str("database", session.CurrentDatabase).
		Str("sql", sql).
		Msg("QUERY_IN")

	// Handle Marmot session commands first (SET marmot_*, LOAD EXTENSION)
	// These are handled before parsing since they control parsing behavior
	if protocol.IsMarmotSessionCommand(sql) {
		return h.handleMarmotCommand(session, sql)
	}

	schemaProvider := func(database, table string) *transform.SchemaInfo {
		if table == "" || h.dbManager == nil {
			return nil
		}
		dbName := database
		if dbName == "" {
			dbName = session.CurrentDatabase
		}
		if dbName == "" {
			return nil
		}

		schemaInfo, err := h.dbManager.GetTranspilerSchema(dbName, table)
		if err != nil {
			return nil
		}
		return schemaInfo
	}
	// Auto-increment id injection looks tables up in the statement's own
	// database when it names one, and in the session's otherwise.
	var schemaLookup protocol.SchemaLookupFunc
	if h.dbManager != nil {
		schemaLookup = protocol.SchemaLookupFunc(schemaProvider)
	}

	// Parse with options based on session state
	stmt := protocol.ParseStatementWithOptions(sql, protocol.ParseOptions{
		SchemaLookup:      schemaLookup,
		NarrowIDs:         h.narrowAllocator(session),
		BoundParams:       params,
		SchemaProvider:    schemaProvider,
		SkipTranspilation: !session.TranspilationEnabled,
		ExtractLiterals:   true, // Enable literal extraction for parameterized execution
	})

	// Handle system variable queries (@@version, DATABASE(), etc.)
	if stmt.Type == protocol.StatementSystemVariable {
		return h.handleSystemQuery(session, stmt)
	}

	// Handle virtual table queries (MARMOT_CLUSTER_NODES, etc.)
	if stmt.Type == protocol.StatementVirtualTable {
		return h.handleVirtualTableQuery(session, stmt)
	}

	log.Debug().
		Uint64("conn_id", session.ConnID).
		Int("stmt_type", int(stmt.Type)).
		Str("table", stmt.TableName).
		Str("database", stmt.Database).
		Str("transpiled_sql", stmt.SQL).
		Str("show_filter", stmt.ShowFilter).
		Str("error", stmt.Error).
		Bool("transpilation", session.TranspilationEnabled).
		Msg("PARSED")

	// Fail fast on statements the parser/transpiler could not handle (e.g. a DDL
	// statement Vitess only partially parsed) instead of forwarding the mangled
	// SQL into the read/2PC path, where it produces a confusing downstream error.
	if stmt.Type == protocol.StatementUnsupported && stmt.Error != "" {
		return nil, protocol.UnsupportedStatementError(stmt)
	}

	// Handle SET commands: extract @@marmot_vec_* vars via Vitess AST; ignore others.
	if stmt.Type == protocol.StatementSet {
		return h.handleSetCommand(session, sql)
	}

	// Handle transaction control statements (BEGIN/COMMIT/ROLLBACK)
	if protocol.IsTransactionControl(stmt) {
		return h.handleTransactionControl(session, stmt)
	}

	// Handle database management commands
	switch stmt.Type {
	case protocol.StatementShowDatabases:
		return h.handleShowDatabases()
	case protocol.StatementUseDatabase:
		return h.handleUseDatabase(session, stmt.Database)
	}

	// Handle metadata queries (for DBeaver compatibility)
	switch stmt.Type {
	case protocol.StatementShowTables:
		dbName := stmt.Database
		if dbName == "" {
			dbName = session.CurrentDatabase
		}
		return h.metadata.HandleShowTables(dbName, stmt.ShowFilter)
	case protocol.StatementShowColumns:
		dbName := stmt.Database
		if dbName == "" {
			dbName = session.CurrentDatabase
		}
		return h.metadata.HandleShowColumns(dbName, stmt.TableName)
	case protocol.StatementShowCreateTable:
		dbName := stmt.Database
		if dbName == "" {
			dbName = session.CurrentDatabase
		}
		return h.metadata.HandleShowCreateTable(dbName, stmt.TableName)
	case protocol.StatementShowIndexes:
		dbName := stmt.Database
		if dbName == "" {
			dbName = session.CurrentDatabase
		}
		return h.metadata.HandleShowIndexes(dbName, stmt.TableName)
	case protocol.StatementShowTableStatus:
		dbName := stmt.Database
		if dbName == "" {
			dbName = session.CurrentDatabase
		}
		return h.metadata.HandleShowTableStatus(dbName, stmt.TableName)
	case protocol.StatementShowEngines:
		return h.handleShowEngines()
	case protocol.StatementInformationSchema:
		return h.metadata.HandleInformationSchema(session.CurrentDatabase, stmt)
	}

	// Set database context from session if not specified in statement
	if stmt.Database == "" {
		stmt.Database = session.CurrentDatabase
	}

	isMutation := protocol.IsMutation(stmt)

	// Reject new write queries when the node is draining (graceful shutdown).
	// Checked before checkDeterminism and coordinator dispatch so we fail fast
	// without touching internal state that requires a real DB.
	if isMutation && h.draining.Load() {
		return nil, protocol.ErrServerShutdown()
	}

	// Check determinism for DML statements before execution
	h.checkDeterminism(stmt)

	// Check for consistency hint
	consistency, found := protocol.ExtractConsistencyHint(sql)

	inTransaction := session.InTransaction()

	// Use configured default if no hint specified (different defaults for reads vs writes)
	if !found {
		if isMutation {
			consistency, _ = protocol.ParseConsistencyLevel(cfg.Config.Replication.DefaultWriteConsist)
		} else {
			consistency, _ = protocol.ParseConsistencyLevel(cfg.Config.Replication.DefaultReadConsist)
		}
	}

	log.Trace().
		Int("stmt_type", int(stmt.Type)).
		Bool("is_mutation", isMutation).
		Str("table", stmt.TableName).
		Msg("Routing query")

	// If in explicit transaction, buffer mutations instead of immediate 2PC
	if inTransaction && isMutation {
		// MySQL has no transactional DDL: DDL ends the open transaction before
		// it runs. Honouring that lets DML later in the transaction see a
		// column the DDL added, which buffering to COMMIT cannot do.
		if causesImplicitCommit(stmt) && cfg.Config.Transaction.DDLImplicitCommit {
			if err := h.implicitCommitBeforeDDL(session, stmt); err != nil {
				return nil, err
			}
			inTransaction = false
		} else if protocol.IsDML(stmt) {
			return h.executeEagerDML(session, stmt, params)
		} else {
			return h.bufferStatement(session, stmt)
		}
	}

	// Normal path - immediate execution (for YCSB and auto-commit clients)
	if isMutation {
		return h.handleMutation(stmt, params, consistency)
	}

	// Vector-query rewrite hook (design §7): intercept vec_match() + vec_distance()
	// SELECTs before the standard read path. Pass-through (info==nil) when the
	// query has no vector predicate or when the engine is not installed.
	if stmt.Type == protocol.StatementSelect {
		info, rewrittenArgs, vecErr := h.maybeRewriteVectorSelect(stmt, params, session)
		if vecErr != nil {
			return nil, vecErr
		}
		if info != nil {
			rs, err := h.executeVectorPlan(stmt, info, rewrittenArgs, consistency)
			if err != nil {
				return nil, err
			}
			h.processFoundRowsResult(session, rs)
			return rs, nil
		}
	}

	// Read-your-own-writes: a plain SELECT inside an explicit transaction
	// that already pinned this database reads from the pinned session so it
	// observes the transaction's own uncommitted writes.
	if stmt.Type == protocol.StatementSelect && inTransaction {
		if rs, handled, readErr := h.tryPinnedRead(session, stmt, params); handled {
			if readErr != nil {
				return nil, readErr
			}
			h.processFoundRowsResult(session, rs)
			return rs, nil
		}
	}

	rs, err := h.handleRead(stmt, params, consistency)
	if err != nil {
		return nil, err
	}
	// Update session.FoundRowsCount for FOUND_ROWS() support
	h.processFoundRowsResult(session, rs)
	return rs, nil
}

// HandleLoadData executes a LOAD DATA LOCAL INFILE payload by reusing the same
// INSERT/replication path as regular mutations.
func (h *CoordinatorHandler) HandleLoadData(session *protocol.ConnectionSession, sql string, data []byte) (*protocol.ResultSet, error) {
	if h.draining.Load() {
		return nil, protocol.ErrServerShutdown()
	}

	stmt := protocol.ParseStatement(sql)
	if stmt.Type != protocol.StatementLoadData {
		return nil, fmt.Errorf("statement is not LOAD DATA")
	}
	// Preserve the original SQL text so replicated peers re-apply the same
	// LOAD DATA LOCAL INFILE semantics (parser normalization can drop LOCAL).
	stmt.SQL = sql
	stmt.LoadDataPayload = data
	database, table, targetErr := protocol.LoadDataTarget(sql)
	if database == "" {
		database = session.CurrentDatabase
	}
	stmt.Database = database

	// A table with a narrow AUTO_INCREMENT column takes its rows as ordinary
	// INSERTs through this handler, so their ids are generated or admitted
	// like any other INSERT's (admitNarrowIDs). Replicated as a statement,
	// every node would instead apply the file itself and let SQLite assign
	// any missing key on its own.
	if targetErr == nil && h.hasNarrowAutoIncrement(database, table) {
		return h.loadNarrowData(session, database, sql, data)
	}

	consistency, _ := protocol.ParseConsistencyLevel(cfg.Config.Replication.DefaultWriteConsist)
	if session.InTransaction() {
		rows, err := loadDataRowCount(stmt)
		if err != nil {
			return nil, err
		}
		rs, err := h.bufferStatement(session, stmt)
		if err != nil {
			return nil, err
		}
		rs.RowsAffected = rows
		return rs, nil
	}
	return h.handleMutation(stmt, nil, consistency)
}

// loadDataRowCount is the number of rows a LOAD DATA statement inserts. Every
// node applies the payload as plain INSERTs in one transaction, so either all
// of its rows are written or the statement fails.
func loadDataRowCount(stmt protocol.Statement) (int64, error) {
	parsed, err := protocol.ParseLoadDataRows(stmt.SQL, stmt.LoadDataPayload)
	if err != nil {
		return 0, err
	}
	return int64(len(parsed.Rows)), nil
}

// loadNarrowData runs a LOAD DATA into a narrow table in database as INSERTs
// through this handler. A target in another database than the session's is
// loaded as its own autocommit work on a session of that database, since an
// explicit transaction commits to the database it began in; inside an open
// transaction that is refused.
func (h *CoordinatorHandler) loadNarrowData(session *protocol.ConnectionSession, database, sql string, data []byte) (*protocol.ResultSet, error) {
	if database == session.CurrentDatabase {
		return protocol.ExecuteLoadDataLocal(session, h, sql, data)
	}
	if session.InTransaction() {
		return nil, transform.NewCodedError(mysqlcode.ErrCodeNotSupportedYet,
			"This version of MySQL doesn't yet support 'LOAD DATA into database `%s` inside a transaction begun in `%s`'",
			database, session.CurrentDatabase)
	}
	target := &protocol.ConnectionSession{
		ConnID:               session.ConnID,
		CurrentDatabase:      database,
		TranspilationEnabled: session.TranspilationEnabled,
	}
	return protocol.ExecuteLoadDataLocal(target, h, sql, data)
}

// hasNarrowAutoIncrement reports whether table has a narrow AUTO_INCREMENT
// column (rules.IsNarrow).
func (h *CoordinatorHandler) hasNarrowAutoIncrement(database, table string) bool {
	if h.dbManager == nil || database == "" || table == "" {
		return false
	}
	info, err := h.dbManager.GetTranspilerSchema(database, table)
	return err == nil && rules.IsNarrow(info)
}

func (h *CoordinatorHandler) handleMutation(stmt protocol.Statement, params []interface{}, consistency protocol.ConsistencyLevel) (*protocol.ResultSet, error) {
	queryStart := time.Now()

	// Generate txnID using Percolator/TiDB pattern: (physical_ms << 18) | logical
	// This guarantees uniqueness by keeping physical and logical in separate bit ranges
	startTS := h.clock.Now()
	txnID := startTS.ToTxnID()

	// Vector DDL is replicated as control metadata. Segment files, rowmaps, and
	// overlays remain node-local derived state.
	if stmt.Type == protocol.StatementCreateVectorIndex || stmt.Type == protocol.StatementDropVectorIndex || stmt.Type == protocol.StatementReindexVectorIndex {
		return h.handleVectorControlMutation(stmt, uint64(txnID), startTS, consistency)
	}

	// Detect DDL and handle differently
	isDDL := stmt.Type == protocol.StatementDDL ||
		stmt.Type == protocol.StatementCreateDatabase ||
		stmt.Type == protocol.StatementDropDatabase

	// Rolling-upgrade gate: while any member does not serve the commit-log
	// pull protocol yet, DDL and CREATE/DROP DATABASE are refused cluster-wide,
	// retryable, until every member is upgraded (LegacyMembersDDLRefusal).
	if isDDL && h.nodeRegistry != nil {
		if legacy := h.nodeRegistry.LegacyLogProtocolMembers(); len(legacy) > 0 {
			telemetry.QueriesTotal.With("ddl", "failed").Inc()
			return nil, NewLegacyMembersDDLRefusal(legacy)
		}
	}

	// Rewrite DDL for idempotency (safe to replay)
	if isDDL {
		originalSQL := stmt.SQL
		stmt.SQL = protocol.RewriteDDLForIdempotency(originalSQL)
		if stmt.SQL != originalSQL {
			log.Debug().
				Str("original", originalSQL).
				Str("rewritten", stmt.SQL).
				Msg("Rewrote DDL for idempotency")
		}
	}

	if isDDL && h.ddlLockMgr != nil {
		// Acquire cluster-wide DDL lock for this database
		lockStart := time.Now()
		_, err := h.ddlLockMgr.AcquireLock(stmt.Database, h.nodeID, uint64(txnID), startTS)
		telemetry.DDLLockWaitSeconds.Observe(time.Since(lockStart).Seconds())
		if err != nil {
			telemetry.QueriesTotal.With("ddl", "failed").Inc()
			telemetry.QueryDurationSeconds.With("ddl").Observe(time.Since(queryStart).Seconds())
			return nil, fmt.Errorf("failed to acquire DDL lock: %w", err)
		}
		// Release lock when done (even if transaction fails)
		defer func() {
			if releaseErr := h.ddlLockMgr.ReleaseLock(stmt.Database, uint64(txnID)); releaseErr != nil {
				log.Error().Err(releaseErr).Str("database", stmt.Database).Msg("Failed to release DDL lock")
			}
		}()
	}

	// CREATE/DROP DATABASE statements carry a fencing generation, stamped from
	// this coordinator's own registry view under the cluster-wide DDL lock
	// above (so the read is not racing another coordinator's create/drop of
	// the same name). A participant's PREPARE gate refuses a stamp below its
	// own local key - see db.DatabaseManager.ApplyDatabaseOp. A failed read leaves DatabaseGeneration at
	// its zero value, which participants treat as "unstamped" and compute
	// locally instead of gating on: a safe, graceful degradation.
	if stmt.Type == protocol.StatementCreateDatabase || stmt.Type == protocol.StatementDropDatabase {
		if h.dbManager != nil {
			generation, live, genErr := h.dbManager.RegistryKeyGeneration(stmt.Database)
			if genErr != nil {
				log.Warn().Err(genErr).Str("database", stmt.Database).Msg("Failed to read database registry; leaving the operation unstamped")
			} else if stmt.Type == protocol.StatementDropDatabase {
				stmt.DatabaseGeneration = generation
			} else if live {
				stmt.DatabaseGeneration = generation // already live: CREATE is a no-op at the current generation
			} else {
				stmt.DatabaseGeneration = generation + 1
			}
		}
	}

	// Get current schema version for this database
	var schemaVersion uint64
	if h.schemaVersionMgr != nil {
		var err error
		schemaVersion, err = h.schemaVersionMgr.GetSchemaVersion(stmt.Database)
		if err != nil {
			log.Warn().Err(err).Str("database", stmt.Database).Msg("Failed to get schema version, using 0")
			schemaVersion = 0
		}
	}

	// Single statement array for now - hooks will populate CDC data
	statements := []protocol.Statement{stmt}

	// For DML operations, try to execute locally with hooks to capture affected rows
	// This captures CDC data for intent-based conflict detection via write intents
	var pendingExec PendingExecution
	var rowsAffected int64 = 1
	if stmt.Type == protocol.StatementLoadData {
		// Replicated as one statement, so no hook counts its rows.
		var err error
		if rowsAffected, err = loadDataRowCount(stmt); err != nil {
			telemetry.QueriesTotal.With("dml", "failed").Inc()
			telemetry.QueryDurationSeconds.With("dml").Observe(time.Since(queryStart).Seconds())
			return nil, err
		}
	}

	// cancelHookCtx is called after pendingExec.Commit/Rollback to release the context
	// CRITICAL: Do NOT call cancel() before Commit/Rollback - Go's database/sql.Tx
	// watches the context and auto-rolls back if cancelled before explicit commit
	var cancelHookCtx context.CancelFunc

	if protocol.IsDML(stmt) && stmt.Database != "" {
		replicatedDB, err := h.dbManager.GetReplicatedDatabase(stmt.Database)
		if err != nil {
			telemetry.QueriesTotal.With("dml", "failed").Inc()
			telemetry.QueryDurationSeconds.With("dml").Observe(time.Since(queryStart).Seconds())
			return nil, fmt.Errorf("failed to get database %s: %w", stmt.Database, err)
		}
		// Use configured lock wait timeout for hook execution (default 50s like MySQL innodb_lock_wait_timeout)
		hookTimeout := 50 * time.Second
		if cfg.Config != nil && cfg.Config.Transaction.LockWaitTimeoutSeconds > 0 {
			hookTimeout = time.Duration(cfg.Config.Transaction.LockWaitTimeoutSeconds) * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), hookTimeout)
		cancelHookCtx = cancel // Store for later - DO NOT call yet
		// Merge extracted-literal params with wire protocol params in
		// serialization order (see protocol.Statement.MergeExecParams).
		execParams := stmt.MergeExecParams(params)
		req := ExecutionRequest{SQL: stmt.SQL, Params: execParams}
		pendingExec, err = replicatedDB.ExecuteLocalWithHooks(ctx, uint64(txnID), req)

		if err != nil {
			cancel() // Only cancel on error
			// DML requires CDC hooks for idempotent replication (INSERT OR REPLACE)
			// Statement-based fallback uses raw SQL which fails on duplicate keys
			// Return error to client so they can retry
			log.Warn().Err(err).Msg("DML execution with CDC hooks failed - client should retry")
			telemetry.QueriesTotal.With("dml", "failed").Inc()
			telemetry.QueryDurationSeconds.With("dml").Observe(time.Since(queryStart).Seconds())
			return nil, fmt.Errorf("DML execution failed: %w", err)
		}
		rowsAffected = pendingExec.GetTotalRowCount()

		// Convert CDC entries directly to statements for replication
		cdcEntries := pendingExec.GetCDCEntries()
		if len(cdcEntries) > 0 {
			statements = make([]protocol.Statement, len(cdcEntries))
			for i, entry := range cdcEntries {
				statements[i] = ConvertToStatement(entry)
			}
			// Keep original SQL in first statement for debugging
			statements[0].SQL = stmt.SQL
			statements[0].Database = stmt.Database
		} else {
			// The hook captured no rows, so the statement matched none (for
			// example a DELETE on an absent key). There is no change to
			// replicate: skip 2PC entirely and report zero rows affected.
			// DML must never fall back to raw SQL replication.
			statements = nil
		}
	}

	// Build transaction for replication. The coordinator commits through CDC
	// replay like remotes, which avoids hookDB/writeDB deadlock.
	txn := &Transaction{
		ID:                    uint64(txnID),
		NodeID:                h.nodeID,
		Statements:            statements,
		StartTS:               startTS,
		WriteConsistency:      consistency,
		Database:              stmt.Database,
		RequiredSchemaVersion: schemaVersion,
	}

	ctx, cancel := context.WithTimeout(context.Background(), writeTimeoutForStatements(txn.Statements))
	defer cancel()

	// Cancel hook context when done (safe even if nil)
	defer func() {
		if cancelHookCtx != nil {
			cancelHookCtx()
		}
	}()

	// Every id the statement put into a narrow AUTO_INCREMENT column must be
	// admitted before it replicates; a refusal fails the statement and
	// releases what its local execution left behind.
	if err := h.admitNarrowIDs(stmt.Database, txn.Statements); err != nil {
		h.writeCoord.abortTransaction(ctx, []uint64{h.nodeID}, txn.ID, txn.Database)
		telemetry.QueriesTotal.With("dml", "failed").Inc()
		telemetry.QueryDurationSeconds.With("dml").Observe(time.Since(queryStart).Seconds())
		return nil, err
	}

	// A DML that matched no rows leaves no statements to replicate. Running 2PC
	// for it would burn a cluster round trip to commit nothing.
	if len(txn.Statements) > 0 {
		if err := h.writeCoord.WriteTransaction(ctx, txn); err != nil {
			queryType := "dml"
			if isDDL {
				queryType = "ddl"
			}
			telemetry.QueriesTotal.With(queryType, "failed").Inc()
			telemetry.QueryDurationSeconds.With(queryType).Observe(time.Since(queryStart).Seconds())
			return nil, err
		}
	}
	// Success - coordinator committed via CDC replay in WriteTransaction.
	// Vector CDC is applied by the transaction commit pipeline on every node.
	// No pendingExec.Commit() needed - hookDB was already rolled back.

	// Publish CDC events if publisher is enabled and we have CDC entries
	if pendingExec != nil {
		cdcEntries := pendingExec.GetCDCEntries()
		if len(cdcEntries) > 0 {
			// Calculate commit timestamp (same as what was used in WriteTransaction)
			commitTS := h.clock.Now()
			h.publishCDCEvents(uint64(txnID), stmt.Database, cdcEntries, commitTS)
		}
	}

	// The DDL's schema version bump is already durable, atomic with the DDL
	// itself, in the database's own SQLite file: TransactionManager
	// bumped and cached it as part of committing txn above. Refresh gossip with
	// the current versions so peers learn it without waiting for their own poll.
	if isDDL && h.schemaVersionMgr != nil && h.nodeRegistry != nil {
		allVersions, err := h.schemaVersionMgr.GetAllSchemaVersions()
		if err != nil {
			log.Error().Err(err).Msg("Failed to get schema versions for gossip")
		} else {
			h.nodeRegistry.UpdateSchemaVersions(allVersions)
		}
	}

	// Record success metrics
	queryType := "dml"
	if isDDL {
		queryType = "ddl"
	}
	telemetry.QueriesTotal.With(queryType, "success").Inc()
	telemetry.QueryDurationSeconds.With(queryType).Observe(time.Since(queryStart).Seconds())
	telemetry.RowsAffected.Observe(float64(rowsAffected))

	rs := &protocol.ResultSet{
		RowsAffected:   rowsAffected,
		CommittedTxnId: uint64(txnID),
	}

	// Only set LastInsertId for INSERT/REPLACE operations (MySQL compliance)
	// UPDATE and DELETE do NOT update LAST_INSERT_ID
	if stmt.Type == protocol.StatementInsert || stmt.Type == protocol.StatementReplace {
		if pendingExec != nil {
			rs.LastInsertId = pendingExec.GetLastInsertId()
		}
	}

	return rs, nil
}

// executeEagerDML runs one DML statement inside an explicit transaction
// eagerly, against a pinned (or newly-pinned) SQLite transaction for
// stmt.Database, and returns the REAL rows-affected/last-insert-id SQLite
// reports - mirroring handleMutation's autocommit pattern but keeping the
// transaction open (via PinnedSession) instead of committing through 2PC
// immediately. The write only becomes durable when the caller later runs
// handleCommit, which replays every pinned session's captured CDC entries
// through the same 2PC path autocommit DML uses.
func (h *CoordinatorHandler) executeEagerDML(session *protocol.ConnectionSession, stmt protocol.Statement, params []interface{}) (*protocol.ResultSet, error) {
	txnState := session.GetTransaction()
	if txnState == nil {
		return nil, fmt.Errorf("no active transaction")
	}
	if stmt.Database == "" {
		return nil, fmt.Errorf("no database selected for statement inside transaction")
	}

	replicatedDB, err := h.dbManager.GetReplicatedDatabase(stmt.Database)
	if err != nil {
		return nil, fmt.Errorf("failed to get database %s: %w", stmt.Database, err)
	}

	st := h.getOrCreatePinnedState(session.ConnID, txnState.TxnID)
	pinned, err := st.getOrPin(stmt.Database, func() (PinnedSession, context.CancelFunc, error) {
		ctx, cancel := context.WithTimeout(context.Background(), pinnedSessionTimeout())
		pinnedSession, err := replicatedDB.BeginPinnedSession(ctx, txnState.TxnID)
		if err != nil {
			cancel()
			return nil, nil, err
		}
		return pinnedSession, cancel, nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to pin transaction on database %s: %w", stmt.Database, err)
	}
	session.MarkPinnedStateActive()

	execParams := stmt.MergeExecParams(params)

	execCtx, cancel := context.WithTimeout(context.Background(), pinnedSessionTimeout())
	defer cancel()
	rowsAffected, lastInsertId, err := pinned.ExecuteStatement(execCtx, stmt.SQL, execParams)
	if err != nil {
		if errors.Is(err, sql.ErrTxDone) {
			// The pinned session's SQLite transaction is gone: it outlived
			// the lock wait and was rolled back. The client is answered 1213
			// (protocol.ConvertToMySQLError), so end the whole transaction as
			// MySQL does: a later COMMIT must find nothing of it to commit.
			_, _ = h.handleRollback(session)
		}
		return nil, fmt.Errorf("DML execution failed: %w", err)
	}

	rs := &protocol.ResultSet{RowsAffected: rowsAffected}
	if stmt.Type == protocol.StatementInsert || stmt.Type == protocol.StatementReplace {
		rs.LastInsertId = lastInsertId
	}
	return rs, nil
}

// tryPinnedRead routes a SELECT to the pinned session for stmt.Database, if
// one exists on this connection's open transaction, so it observes the
// transaction's own uncommitted writes (read-your-own-writes). handled is
// false when there is no pinned session for this database (or no open
// transaction), meaning the caller should fall through to the normal read
// path - reads before any DML, or on a database nothing has written to yet.
func (h *CoordinatorHandler) tryPinnedRead(session *protocol.ConnectionSession, stmt protocol.Statement, params []interface{}) (*protocol.ResultSet, bool, error) {
	st := h.lookupPinnedState(session.ConnID)
	if st == nil {
		return nil, false, nil
	}
	pinned, ok := st.get(stmt.Database)
	if !ok {
		return nil, false, nil
	}

	execParams := stmt.MergeExecParams(params)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	columns, rows, err := pinned.Query(ctx, stmt.SQL, execParams)
	if err != nil {
		return nil, true, err
	}

	return buildResultSetFromRows(columns, rows), true, nil
}

func (h *CoordinatorHandler) handleVectorControlMutation(
	stmt protocol.Statement,
	txnID uint64,
	startTS hlc.Timestamp,
	consistency protocol.ConsistencyLevel,
) (*protocol.ResultSet, error) {
	if h.dbManager == nil {
		return nil, fmt.Errorf("vector index: database manager not available")
	}
	vecMgr := h.dbManager.GetVectorIndexManager()
	if vecMgr == nil {
		return nil, fmt.Errorf("vector index support not enabled")
	}

	if stmt.Database == "" {
		return nil, fmt.Errorf("vector index: no database selected; use USE <database> first")
	}

	ctx := context.Background()
	change := common.VectorIndexChange{
		Database:            stmt.Database,
		IndexName:           stmt.VectorIndexName,
		TableName:           stmt.TableName,
		ColumnName:          stmt.VectorColumnName,
		Metric:              stmt.VectorMetric,
		Dim:                 stmt.VectorDim,
		Nlist:               stmt.VectorNlist,
		Nprobe:              stmt.VectorNprobe,
		AutoTuneNlist:       stmt.VectorNlist == 0,
		AutoTuneNprobe:      stmt.VectorNprobe == 0,
		TargetPartitionSize: common.DefaultVectorTargetPartitionSize,
		MaxNorm:             stmt.VectorMaxNorm,
		TrainerVersion:      common.VectorControlTrainerVersion,
		CodecVersion:        common.VectorControlCodecVersion,
		CreatedAt:           time.Now().UnixNano(),
	}

	switch stmt.Type {
	case protocol.StatementCreateVectorIndex:
		meta, err := vecMgr.ResolveCreateIndexMeta(ctx, common.VectorIndexMeta{
			IndexName:  stmt.VectorIndexName,
			TableName:  stmt.TableName,
			ColumnName: stmt.VectorColumnName,
			Database:   stmt.Database,
			Metric:     stmt.VectorMetric,
			Dim:        stmt.VectorDim,
			Nlist:      stmt.VectorNlist,
			Nprobe:     stmt.VectorNprobe,
			MaxNorm:    stmt.VectorMaxNorm,
			Status:     "building",
			CreatedAt:  time.Now().UnixNano(),
		})
		if err != nil {
			return nil, fmt.Errorf("create vector index: %w", err)
		}
		change = common.VectorIndexChange{
			Action:              common.VectorIndexActionCreate,
			Database:            meta.Database,
			IndexName:           meta.IndexName,
			TableName:           meta.TableName,
			ColumnName:          meta.ColumnName,
			Metric:              meta.Metric,
			Dim:                 meta.Dim,
			Nlist:               meta.Nlist,
			Nprobe:              meta.Nprobe,
			AutoTuneNlist:       meta.AutoTuneNlist,
			AutoTuneNprobe:      meta.AutoTuneNprobe,
			TargetPartitionSize: meta.TargetPartitionSize,
			MaxNorm:             meta.MaxNorm,
			TrainerVersion:      common.VectorControlTrainerVersion,
			CodecVersion:        common.VectorControlCodecVersion,
			CreatedAt:           meta.CreatedAt,
		}

	case protocol.StatementDropVectorIndex:
		change.Action = common.VectorIndexActionDrop

	case protocol.StatementReindexVectorIndex:
		change.Action = common.VectorIndexActionReindex

	default:
		return nil, fmt.Errorf("unknown vector DDL type: %d", stmt.Type)
	}

	controlStmt := protocol.Statement{
		Type:              stmt.Type,
		TableName:         change.TableName,
		Database:          change.Database,
		VectorIndexName:   change.IndexName,
		VectorColumnName:  change.ColumnName,
		VectorMetric:      change.Metric,
		VectorDim:         change.Dim,
		VectorNlist:       change.Nlist,
		VectorNprobe:      change.Nprobe,
		VectorMaxNorm:     change.MaxNorm,
		VectorIndexChange: &change,
	}

	var schemaVersion uint64
	if h.schemaVersionMgr != nil {
		if version, err := h.schemaVersionMgr.GetSchemaVersion(stmt.Database); err == nil {
			schemaVersion = version
		}
	}
	txn := &Transaction{
		ID:                    txnID,
		NodeID:                h.nodeID,
		Statements:            []protocol.Statement{controlStmt},
		StartTS:               startTS,
		WriteConsistency:      consistency,
		Database:              stmt.Database,
		RequiredSchemaVersion: schemaVersion,
	}
	writeCtx, cancel := context.WithTimeout(context.Background(), writeTimeoutForStatements(txn.Statements))
	defer cancel()
	if err := h.writeCoord.WriteTransaction(writeCtx, txn); err != nil {
		return nil, err
	}
	return &protocol.ResultSet{RowsAffected: 0, CommittedTxnId: txnID}, nil
}

// buildResultSetFromRows converts column names and row maps (the shape both
// ReadCoordinator.ReadTransaction and PinnedSession.Query return) into a
// protocol.ResultSet, inferring column types from the values themselves.
func buildResultSetFromRows(columns []string, rows []map[string]interface{}) *protocol.ResultSet {
	rs := &protocol.ResultSet{
		Columns: make([]protocol.ColumnDef, 0),
		Rows:    make([][]interface{}, 0),
	}

	if len(rows) == 0 && len(columns) == 0 {
		return rs
	}

	// Use columns from response if available (preserves order)
	if len(columns) > 0 {
		for _, colName := range columns {
			rs.Columns = append(rs.Columns, protocol.ColumnDef{Name: colName})
		}
	} else if len(rows) > 0 {
		// Fallback: Infer columns from first row (sorted for consistent order)
		firstRow := rows[0]
		colNames := make([]string, 0, len(firstRow))
		for colName := range firstRow {
			colNames = append(colNames, colName)
		}
		sort.Strings(colNames)
		for _, colName := range colNames {
			rs.Columns = append(rs.Columns, protocol.ColumnDef{Name: colName})
		}
	}

	for _, rowMap := range rows {
		row := make([]interface{}, len(rs.Columns))
		for i, col := range rs.Columns {
			row[i] = rowMap[col.Name]
		}
		rs.Rows = append(rs.Rows, row)
	}

	// Column types come from the values themselves: SQLite types values, not
	// columns, and strict clients refuse to decode a number out of a column
	// declared as text.
	for i, t := range protocol.InferColumnTypes(rs.Rows, len(rs.Columns)) {
		rs.Columns[i].Type = t
	}

	return rs
}

func (h *CoordinatorHandler) handleRead(stmt protocol.Statement, params []interface{}, consistency protocol.ConsistencyLevel) (*protocol.ResultSet, error) {
	queryStart := time.Now()

	// Merge extracted-literal params with wire protocol params in
	// serialization order (see protocol.Statement.MergeExecParams).
	execParams := stmt.MergeExecParams(params)

	req := &ReadRequest{
		Query:       stmt.SQL,
		Args:        execParams,
		SnapshotTS:  h.clock.Now(),
		Consistency: consistency,
		TableName:   stmt.TableName,
		Database:    stmt.Database,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := h.readCoord.ReadTransaction(ctx, req)
	if err != nil {
		log.Warn().
			Err(err).
			Str("database", stmt.Database).
			Str("table", stmt.TableName).
			Str("sql", stmt.SQL).
			Msg("Returning error to client: read transaction failed")
		telemetry.QueriesTotal.With("select", "failed").Inc()
		telemetry.QueryDurationSeconds.With("select").Observe(time.Since(queryStart).Seconds())
		return nil, err
	}

	if !resp.Success {
		log.Warn().
			Str("error", resp.Error).
			Str("database", stmt.Database).
			Str("table", stmt.TableName).
			Str("sql", stmt.SQL).
			Msg("Returning error to client: read transaction unsuccessful")
		telemetry.QueriesTotal.With("select", "failed").Inc()
		telemetry.QueryDurationSeconds.With("select").Observe(time.Since(queryStart).Seconds())
		return nil, fmt.Errorf("%s", resp.Error)
	}

	// Convert to protocol.ResultSet
	rs := buildResultSetFromRows(resp.Columns, resp.Rows)

	// Record success metrics
	telemetry.QueriesTotal.With("select", "success").Inc()
	telemetry.QueryDurationSeconds.With("select").Observe(time.Since(queryStart).Seconds())
	telemetry.RowsReturned.Observe(float64(len(rs.Rows)))

	return rs, nil
}

// processFoundRowsResult handles FOUND_ROWS() support by:
// 1. Detecting __marmot_found_rows column (from SQL_CALC_FOUND_ROWS transformation)
// 2. Extracting the count value and storing in session.FoundRowsCount
// 3. Stripping the internal column from the result
// 4. For regular SELECTs, storing len(rows) as FoundRowsCount
func (h *CoordinatorHandler) processFoundRowsResult(session *protocol.ConnectionSession, rs *protocol.ResultSet) {
	if rs == nil {
		return
	}

	// Check for __marmot_found_rows column (appended by SQL_CALC_FOUND_ROWS transformation)
	foundRowsColIdx := -1
	for i, col := range rs.Columns {
		if col.Name == transform.FoundRowsColumnName {
			foundRowsColIdx = i
			break
		}
	}

	if foundRowsColIdx >= 0 && len(rs.Rows) > 0 {
		// Extract count from first row's __marmot_found_rows column
		if val := rs.Rows[0][foundRowsColIdx]; val != nil {
			switch v := val.(type) {
			case int64:
				session.FoundRowsCount.Store(v)
			case int:
				session.FoundRowsCount.Store(int64(v))
			case float64:
				// Check for overflow before converting
				if v > float64(math.MaxInt64) || v < float64(math.MinInt64) {
					session.FoundRowsCount.Store(0)
				} else {
					session.FoundRowsCount.Store(int64(v))
				}
			case string:
				if parsed, err := strconv.ParseInt(v, 10, 64); err == nil {
					session.FoundRowsCount.Store(parsed)
				}
			case []byte:
				if parsed, err := strconv.ParseInt(string(v), 10, 64); err == nil {
					session.FoundRowsCount.Store(parsed)
				}
			}
		}

		// Strip the __marmot_found_rows column from results
		rs.Columns = append(rs.Columns[:foundRowsColIdx], rs.Columns[foundRowsColIdx+1:]...)
		for i := range rs.Rows {
			rs.Rows[i] = append(rs.Rows[i][:foundRowsColIdx], rs.Rows[i][foundRowsColIdx+1:]...)
		}
	} else {
		// Regular SELECT: store row count as FOUND_ROWS() value
		session.FoundRowsCount.Store(int64(len(rs.Rows)))
	}
}

func (h *CoordinatorHandler) handleSystemQuery(session *protocol.ConnectionSession, stmt protocol.Statement) (*protocol.ResultSet, error) {
	config := handlers.SystemVarConfig{
		ReadOnly:       false,
		VersionComment: "Marmot",
		ConnID:         session.ConnID,
		CurrentDB:      session.CurrentDatabase,
		FoundRowsCount: session.FoundRowsCount.Load(),
		LastInsertId:   session.LastInsertId.Load(),
	}
	return handlers.HandleSystemVariableQuery(stmt, config)
}

// handleVirtualTableQuery handles queries to Marmot virtual tables (MARMOT_CLUSTER_NODES, etc.)
func (h *CoordinatorHandler) handleVirtualTableQuery(session *protocol.ConnectionSession, stmt protocol.Statement) (*protocol.ResultSet, error) {
	switch stmt.VirtualTableType {
	case protocol.VirtualTableClusterNodes:
		return h.handleClusterNodesQuery()
	default:
		return nil, fmt.Errorf("unknown virtual table type: %d", stmt.VirtualTableType)
	}
}

// handleClusterNodesQuery returns current cluster membership state
func (h *CoordinatorHandler) handleClusterNodesQuery() (*protocol.ResultSet, error) {
	// Get cluster state from node registry
	rawNodes := h.nodeRegistry.GetAll()

	// Extract fields using reflection/type assertion
	nodes := make([]*NodeState, 0, len(rawNodes))
	for _, n := range rawNodes {
		// Type assert to access fields
		// The underlying type is *grpc.NodeState but we avoid import cycle
		// So we use reflection-like field access via any
		nMap := make(map[string]interface{})

		// Use reflection to extract fields
		nVal := reflect.ValueOf(n)
		if nVal.Kind() == reflect.Ptr {
			nVal = nVal.Elem()
		}

		nMap["NodeId"] = nVal.FieldByName("NodeId").Uint()
		nMap["Address"] = nVal.FieldByName("Address").String()
		nMap["Incarnation"] = nVal.FieldByName("Incarnation").Uint()

		statusVal := nVal.FieldByName("Status")
		statusInt := int32(statusVal.Int())

		nodes = append(nodes, &NodeState{
			NodeId:      nMap["NodeId"].(uint64),
			Address:     nMap["Address"].(string),
			Status:      NodeStatus(statusInt),
			Incarnation: nMap["Incarnation"].(uint64),
		})
	}

	// Build result set
	columns := []protocol.ColumnDef{
		{Name: "node_id", Type: 0x08},     // MYSQL_TYPE_LONGLONG
		{Name: "address", Type: 0xFD},     // MYSQL_TYPE_VAR_STRING
		{Name: "status", Type: 0xFD},      // MYSQL_TYPE_VAR_STRING
		{Name: "incarnation", Type: 0x08}, // MYSQL_TYPE_LONGLONG
	}

	rows := make([][]interface{}, 0, len(nodes))
	for _, node := range nodes {
		row := []interface{}{
			node.NodeId,
			node.Address,
			node.Status.String(),
			node.Incarnation,
		}
		rows = append(rows, row)
	}

	return &protocol.ResultSet{
		Columns: columns,
		Rows:    rows,
	}, nil
}

// handleTransactionControl handles BEGIN, COMMIT, and ROLLBACK statements
func (h *CoordinatorHandler) handleTransactionControl(session *protocol.ConnectionSession, stmt protocol.Statement) (*protocol.ResultSet, error) {
	switch stmt.Type {
	case protocol.StatementBegin:
		return h.handleBegin(session)
	case protocol.StatementCommit:
		return h.handleCommit(session)
	case protocol.StatementRollback:
		return h.handleRollback(session)
	default:
		// Savepoint and other transaction control - just return OK for now
		log.Debug().
			Int("stmt_type", int(stmt.Type)).
			Msg("Unsupported transaction control statement, returning OK")
		return nil, nil
	}
}

// handleBegin starts a new explicit transaction
func (h *CoordinatorHandler) handleBegin(session *protocol.ConnectionSession) (*protocol.ResultSet, error) {
	if session.InTransaction() {
		// MySQL allows nested BEGIN but it implicitly commits the previous transaction
		// For simplicity, we'll just ignore nested BEGIN (like MySQL with autocommit)
		log.Debug().
			Uint64("conn_id", session.ConnID).
			Msg("BEGIN while already in transaction - ignoring")
		return nil, nil
	}

	// Generate txnID using Percolator/TiDB pattern: (physical_ms << 18) | logical
	// This guarantees uniqueness by keeping physical and logical in separate bit ranges
	// Retry up to 3 times if we somehow generate a duplicate (safety net)
	var txnID uint64
	var startTS hlc.Timestamp
	for attempt := 0; attempt < 3; attempt++ {
		startTS = h.clock.Now()
		txnID = startTS.ToTxnID()

		// Check for duplicate (this should never happen with proper HLC)
		if existing, loaded := h.recentTxnIDs.LoadOrStore(txnID, session.ConnID); loaded {
			log.Error().
				Uint64("conn_id", session.ConnID).
				Uint64("txn_id", txnID).
				Uint64("existing_conn_id", existing.(uint64)).
				Int("attempt", attempt).
				Int64("wall_time", startTS.WallTime).
				Int32("logical", startTS.Logical).
				Msg("CRITICAL: Duplicate txn_id detected in handleBegin!")
			continue // retry with new timestamp
		}
		break // unique txnID
	}

	session.BeginTransaction(txnID, startTS, session.CurrentDatabase)

	log.Debug().
		Uint64("conn_id", session.ConnID).
		Uint64("txn_id", txnID).
		Str("database", session.CurrentDatabase).
		Msg("BEGIN: Started explicit transaction")

	return nil, nil // OK response
}

// handleCommit commits the accumulated statements via 2PC
func (h *CoordinatorHandler) handleCommit(session *protocol.ConnectionSession) (*protocol.ResultSet, error) {
	if !session.InTransaction() {
		// No active transaction - just return OK (MySQL behavior)
		log.Debug().
			Uint64("conn_id", session.ConnID).
			Msg("COMMIT without active transaction - ignoring")
		return nil, nil
	}

	txnState := session.GetTransaction()
	pinnedState := h.takePinnedState(session.ConnID)

	bufferedCount := 0
	hadPinnedState := false
	if txnState != nil {
		bufferedCount = len(txnState.Statements)
		hadPinnedState = txnState.HadPinnedState
	}
	if bufferedCount == 0 && (pinnedState == nil || pinnedState.isEmpty()) {
		session.EndTransaction()
		if hadPinnedState {
			// This transaction did pin eager-execution state at some point
			// (executeEagerDML ran and called MarkPinnedStateActive), but
			// that state is gone now without this COMMIT having read it -
			// e.g. a concurrent forward-session eviction took and released
			// it out from under an in-flight COMMIT. Reporting OK here would
			// silently drop an already-executed write, so fail loud instead
			// of taking the empty-transaction fast path.
			log.Error().
				Uint64("conn_id", session.ConnID).
				Uint64("txn_id", txnState.TxnID).
				Msg("COMMIT: pinned transaction state missing at commit time; refusing to report success")
			return nil, fmt.Errorf("transaction state for conn_id=%d txn_id=%d was lost before commit", session.ConnID, txnState.TxnID)
		}
		// Empty transaction - just clear and return OK
		log.Debug().
			Uint64("conn_id", session.ConnID).
			Msg("COMMIT: Empty transaction")
		return nil, nil
	}

	log.Debug().
		Uint64("conn_id", session.ConnID).
		Uint64("txn_id", txnState.TxnID).
		Int("stmt_count", bufferedCount).
		Msg("COMMIT: Executing batched transaction via 2PC")

	// Gather CDC entries already captured by every pinned (eager) session,
	// plus whatever non-DML statements are still buffered (DDL when the
	// implicit-commit flag is off, DCL, LOAD DATA, etc.) - DML never reaches
	// txnState.Statements anymore, it executed eagerly via executeEagerDML.
	enrichedStatements := make([]protocol.Statement, 0, bufferedCount)
	var totalRowsAffected int64
	allCDCEntries := make([]common.CDCEntry, 0) // Collect all CDC entries for publishing

	if pinnedState != nil {
		for _, database := range pinnedState.databasesSorted() {
			pinned, ok := pinnedState.get(database)
			if !ok {
				continue
			}
			cdcEntries := pinned.CDCEntries()
			if len(cdcEntries) == 0 {
				continue
			}
			allCDCEntries = append(allCDCEntries, cdcEntries...)
			for _, entry := range cdcEntries {
				cdcStmt := ConvertToStatement(entry)
				cdcStmt.Database = database
				enrichedStatements = append(enrichedStatements, cdcStmt)
			}
			totalRowsAffected += int64(len(cdcEntries))
		}
	}

	for _, stmt := range txnState.Statements {
		enrichedStatements = append(enrichedStatements, stmt)
	}

	// Release every pinned SQLite transaction now that its CDC entries have
	// been read out - mirrors ExecuteLocalWithHooks's hookDB, which is rolled
	// back immediately after capturing CDC data and well before 2PC's local
	// commit runs (db/db_integration.go ExecuteLocalWithHooks). SQLite allows
	// only one writer for the whole file: leaving the pinned transaction open
	// through WriteTransaction below would contend with 2PC's own local write
	// (TransactionManager.applyCDCEntries) on a different connection and
	// deadlock until SQLite's busy timeout gives up with "database is
	// locked" - confirmed by TestNoopDMLInExplicitTransaction failing that
	// way when release was ordered after WriteTransaction as originally
	// specified. Never commits - see PinnedSession's doc comment; the actual
	// write only becomes durable via CDC replay in WriteTransaction below.
	if pinnedState != nil {
		pinnedState.releaseAll()
	}

	// Create 2PC transaction with CDC-enriched statements
	txn := &Transaction{
		ID:                    txnState.TxnID,
		NodeID:                h.nodeID,
		Statements:            enrichedStatements,
		StartTS:               txnState.StartTS,
		WriteConsistency:      protocol.ConsistencyQuorum, // Default to quorum for explicit transactions
		Database:              txnState.Database,
		RequiredSchemaVersion: 0,
	}

	// Get schema version if schema manager is available
	if h.schemaVersionMgr != nil {
		schemaVersion, err := h.schemaVersionMgr.GetSchemaVersion(txnState.Database)
		if err != nil {
			log.Warn().Err(err).Str("database", txnState.Database).Msg("Failed to get schema version for transaction")
		} else {
			txn.RequiredSchemaVersion = schemaVersion
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), writeTimeoutForStatements(txn.Statements))
	defer cancel()

	// Every id the transaction put into a narrow AUTO_INCREMENT column must be
	// admitted before it replicates; a refusal fails the COMMIT. DML that
	// matched no rows leaves nothing to replicate. A transaction whose
	// statements all collapsed that way is a no-op and skips 2PC.
	err := h.admitNarrowIDs(txn.Database, txn.Statements)
	if err != nil {
		h.writeCoord.abortTransaction(ctx, []uint64{h.nodeID}, txn.ID, txn.Database)
	} else if len(txn.Statements) > 0 {
		err = h.writeCoord.WriteTransaction(ctx, txn)
	}

	// Clear transaction state regardless of outcome
	session.EndTransaction()
	// Cleanup from recentTxnIDs to prevent memory growth
	h.recentTxnIDs.Delete(txnState.TxnID)

	if err != nil {
		log.Error().
			Err(err).
			Uint64("conn_id", session.ConnID).
			Uint64("txn_id", txnState.TxnID).
			Int("stmt_count", len(txnState.Statements)).
			Msg("COMMIT: 2PC failed")
		return nil, err
	}

	// Publish CDC events if publisher is enabled and we have CDC entries
	if len(allCDCEntries) > 0 {
		commitTS := h.clock.Now()
		h.publishCDCEvents(txnState.TxnID, txnState.Database, allCDCEntries, commitTS)
	}

	log.Debug().
		Uint64("conn_id", session.ConnID).
		Uint64("txn_id", txnState.TxnID).
		Int("stmt_count", len(enrichedStatements)).
		Int64("rows_affected", totalRowsAffected).
		Msg("COMMIT: Transaction committed successfully")

	return &protocol.ResultSet{
		RowsAffected:   totalRowsAffected,
		CommittedTxnId: txnState.TxnID,
	}, nil
}

// handleRollback discards the accumulated statements
func (h *CoordinatorHandler) handleRollback(session *protocol.ConnectionSession) (*protocol.ResultSet, error) {
	if !session.InTransaction() {
		// No active transaction - just return OK
		log.Debug().
			Uint64("conn_id", session.ConnID).
			Msg("ROLLBACK without active transaction - ignoring")
		return nil, nil
	}

	txnState := session.GetTransaction()
	stmtCount := 0
	var txnID uint64
	if txnState != nil {
		stmtCount = len(txnState.Statements)
		txnID = txnState.TxnID
	}

	// Release every pinned eager-execution session; PinnedSession.Release
	// always rolls back, so this discards their writes.
	if pinnedState := h.takePinnedState(session.ConnID); pinnedState != nil {
		pinnedState.releaseAll()
	}

	// Just discard the buffer - no network activity needed
	session.EndTransaction()
	// Cleanup from recentTxnIDs to prevent memory growth
	if txnID != 0 {
		h.recentTxnIDs.Delete(txnID)
	}

	log.Debug().
		Uint64("conn_id", session.ConnID).
		Int("discarded_stmts", stmtCount).
		Msg("ROLLBACK: Discarded buffered statements")

	return nil, nil // OK response
}

// CloseSession releases any pinned eager-execution transaction state left
// open when a connection ends without an explicit COMMIT or ROLLBACK - a
// disconnected client, or (via write forwarding) an evicted/expired forward
// session. Satisfies protocol.SessionCloser.
func (h *CoordinatorHandler) CloseSession(session *protocol.ConnectionSession) {
	if session == nil {
		return
	}
	if pinnedState := h.takePinnedState(session.ConnID); pinnedState != nil {
		pinnedState.releaseAll()
	}
	if session.InTransaction() {
		txnState := session.GetTransaction()
		session.EndTransaction()
		if txnState != nil {
			h.recentTxnIDs.Delete(txnState.TxnID)
		}
	}
}

// bufferStatement adds a mutation to the active transaction buffer
// causesImplicitCommit reports whether a statement ends an open transaction
// before it runs, as MySQL's "statements that cause an implicit commit" do.
// Schema changes qualify; DML does not.
func causesImplicitCommit(stmt protocol.Statement) bool {
	switch stmt.Type {
	case protocol.StatementDDL,
		protocol.StatementCreateDatabase,
		protocol.StatementDropDatabase,
		protocol.StatementCreateVectorIndex,
		protocol.StatementDropVectorIndex,
		protocol.StatementReindexVectorIndex:
		return true
	default:
		return false
	}
}

// implicitCommitBeforeDDL commits the statements buffered so far and closes the
// transaction, so the DDL that follows runs on its own.
//
// The commit happens first and its failure is reported without running the DDL,
// matching MySQL: the transaction is ended by the attempt either way, so the
// session is left with no transaction open regardless of the outcome.
func (h *CoordinatorHandler) implicitCommitBeforeDDL(session *protocol.ConnectionSession, stmt protocol.Statement) error {
	log.Debug().
		Uint64("conn_id", session.ConnID).
		Int("stmt_type", int(stmt.Type)).
		Msg("DDL in transaction: committing buffered statements first")

	// handleCommit ends the transaction whether or not anything was buffered.
	if _, err := h.handleCommit(session); err != nil {
		return fmt.Errorf("implicit commit before DDL failed: %w", err)
	}
	return nil
}

func (h *CoordinatorHandler) bufferStatement(session *protocol.ConnectionSession, stmt protocol.Statement) (*protocol.ResultSet, error) {
	session.AddStatement(stmt)

	txnState := session.GetTransaction()
	stmtCount := 0
	if txnState != nil {
		stmtCount = len(txnState.Statements)
	}

	log.Debug().
		Uint64("conn_id", session.ConnID).
		Str("table", stmt.TableName).
		Int("stmt_type", int(stmt.Type)).
		Int("buffered_count", stmtCount).
		Msg("Buffered statement in transaction")

	// Return OK immediately (optimistic - actual execution on COMMIT)
	return &protocol.ResultSet{
		RowsAffected: 1,
	}, nil
}

// publishCDCEvents publishes CDC events to the publisher registry if enabled
func (h *CoordinatorHandler) publishCDCEvents(txnID uint64, database string, cdcEntries []common.CDCEntry, commitTS hlc.Timestamp) {
	h.publisherMu.RLock()
	defer h.publisherMu.RUnlock()
	registry := h.publisherRegistry

	if registry == nil || len(cdcEntries) == 0 {
		return
	}

	if err := registry.AppendCDC(txnID, database, cdcEntries, commitTS.WallTime, h.nodeID); err != nil {
		log.Error().Err(err).
			Uint64("txn_id", txnID).
			Str("database", database).
			Int("entries", len(cdcEntries)).
			Msg("Failed to append CDC events to publish log")
		// Don't fail the transaction - just log the error
	} else {
		log.Debug().
			Uint64("txn_id", txnID).
			Str("database", database).
			Int("entries", len(cdcEntries)).
			Msg("Published CDC events")
	}
}

// checkDeterminism checks if a DML statement is deterministic and logs if not.
func (h *CoordinatorHandler) checkDeterminism(stmt protocol.Statement) {
	if !protocol.IsDML(stmt) || stmt.Database == "" {
		return
	}

	replicatedDB, err := h.dbManager.GetReplicatedDatabase(stmt.Database)
	if err != nil {
		return
	}

	schemaCacheIface := replicatedDB.GetSchemaCache()
	if schemaCacheIface == nil {
		return
	}

	type schemaCacheProvider interface {
		BuildDeterminismSchema() *determinism.Schema
	}

	schemaCache, ok := schemaCacheIface.(schemaCacheProvider)
	if !ok {
		return
	}

	detSchema := schemaCache.BuildDeterminismSchema()
	result := determinism.CheckSQLWithSchema(stmt.SQL, detSchema)
	if !result.IsDeterministic {
		log.Debug().
			Str("sql", stmt.SQL).
			Str("reason", result.Reason).
			Msg("Non-deterministic DML detected")
	}
}

// handleMarmotCommand handles Marmot session commands (SET marmot_*, LOAD EXTENSION).
func (h *CoordinatorHandler) handleMarmotCommand(session *protocol.ConnectionSession, sql string) (*protocol.ResultSet, error) {
	// Handle SET marmot_transpilation
	if varType, value, matched := protocol.ParseMarmotSetCommand(sql); matched {
		if varType == "transpilation" {
			session.TranspilationEnabled = (value == "ON")
			log.Debug().
				Uint64("conn_id", session.ConnID).
				Bool("transpilation", session.TranspilationEnabled).
				Msg("Session transpilation updated")
			return nil, nil
		}
	}

	// Handle LOAD EXTENSION
	if extName, matched := protocol.ParseLoadExtensionCommand(sql); matched {
		extLoader := protocol.GetExtensionLoader()
		if extLoader == nil {
			return nil, fmt.Errorf("extension loading not configured (no extensions.directory set)")
		}

		if err := extLoader.LoadExtensionGlobally(extName); err != nil {
			return nil, err
		}

		log.Info().
			Uint64("conn_id", session.ConnID).
			Str("extension", extName).
			Msg("Extension loaded globally")
		return nil, nil
	}

	return nil, fmt.Errorf("unrecognized marmot command: %s", sql)
}

// handleSetCommand processes a StatementSet. It extracts any @@marmot_vec_*
// variables via the Vitess AST and applies them to the session. All other SET
// vars (@@autocommit, @@sql_mode, etc.) are silently accepted as no-ops, which
// is the existing behaviour for non-vec SET statements.
func (h *CoordinatorHandler) handleSetCommand(session *protocol.ConnectionSession, sql string) (*protocol.ResultSet, error) {
	updates, err := protocol.ExtractVecSessionVarUpdates(sql)
	if err != nil {
		return nil, err
	}
	for _, u := range updates {
		if applyErr := session.VecVars.Apply(u.Name, u.Value); applyErr != nil {
			return nil, applyErr
		}
	}
	return nil, nil
}
