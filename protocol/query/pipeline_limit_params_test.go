package query

import (
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

// TestPipeline_LimitPlaceholdersKeepBindOrder pins that a prepared LIMIT with
// two placeholders still gets its values in MySQL order once transpiled.
// Placeholders are serialized as bare ?, which SQLite binds in the order they
// appear, so rewriting LIMIT ?, ? to LIMIT ? OFFSET ? used to bind the offset
// as the count and the count as the offset.
func TestPipeline_LimitPlaceholdersKeepBindOrder(t *testing.T) {
	pipeline, err := NewPipeline(100, nil)
	if err != nil {
		t.Fatalf("Failed to create pipeline: %v", err)
	}
	defer pipeline.Close()

	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE kv (k TEXT PRIMARY KEY)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec("INSERT INTO kv VALUES ('k1-a'), ('k1-b'), ('k1-c'), ('k1-d'), ('k2-a')"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	tests := []struct {
		name   string
		query  string
		params []interface{}
		want   []string
	}{
		{
			name:   "LIMIT offset, count",
			query:  "SELECT k FROM kv ORDER BY k LIMIT ?, ?",
			params: []interface{}{1, 2},
			want:   []string{"k1-b", "k1-c"},
		},
		{
			name:   "LIMIT count OFFSET offset",
			query:  "SELECT k FROM kv ORDER BY k LIMIT ? OFFSET ?",
			params: []interface{}{2, 1},
			want:   []string{"k1-b", "k1-c"},
		},
		{
			name:   "LIMIT offset, count after another placeholder",
			query:  "SELECT k FROM kv WHERE k LIKE ? ORDER BY k LIMIT ?, ?",
			params: []interface{}{"k1-%", 2, 1},
			want:   []string{"k1-c"},
		},
		{
			name:   "LIMIT with a literal offset",
			query:  "SELECT k FROM kv ORDER BY k LIMIT 3, ?",
			params: []interface{}{1},
			want:   []string{"k1-d"},
		},
		{
			name:   "LIMIT with a literal count",
			query:  "SELECT k FROM kv ORDER BY k LIMIT ?, 1",
			params: []interface{}{3},
			want:   []string{"k1-d"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := NewContext(tt.query, tt.params)
			if err := pipeline.Process(ctx); err != nil {
				t.Fatalf("pipeline.Process: %v", err)
			}
			if len(ctx.Output.Statements) != 1 {
				t.Fatalf("got %d statements, want 1", len(ctx.Output.Statements))
			}
			stmt := ctx.Output.Statements[0]

			rows, err := db.Query(stmt.SQL, stmt.Params...)
			if err != nil {
				t.Fatalf("query %q: %v", stmt.SQL, err)
			}
			defer rows.Close()
			var got []string
			for rows.Next() {
				var k string
				if err := rows.Scan(&k); err != nil {
					t.Fatalf("scan: %v", err)
				}
				got = append(got, k)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows: %v", err)
			}

			if len(got) != len(tt.want) {
				t.Fatalf("%q with %v: got %v, want %v", stmt.SQL, tt.params, got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("%q with %v: got %v, want %v", stmt.SQL, tt.params, got, tt.want)
				}
			}
		})
	}
}
