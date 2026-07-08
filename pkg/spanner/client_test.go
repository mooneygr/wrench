// Copyright (c) 2020 Mercari, Inc.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy of
// this software and associated documentation files (the "Software"), to deal in
// the Software without restriction, including without limitation the rights to
// use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
// the Software, and to permit persons to whom the Software is furnished to do so,
// subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
// FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
// COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
// IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
// CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

package spanner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"cloud.google.com/go/spanner"
	databasepb "cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"
)

const (
	singerTable    = "Singers"
	migrationTable = "SchemaMigrations"
)

type (
	column struct {
		ColumnName  string `spanner:"column_name"`
		SpannerType string `spanner:"spanner_type"`
		IsNullable  string `spanner:"is_nullable"`
	}

	singer struct {
		SingerID  string
		FirstName string
	}

	migration struct {
		Version int64
		Dirty   bool
	}

	migrationRecord struct {
		Version     int64
		Dirty       bool
		OperationID spanner.NullString
	}
)

const (
	envSpannerProjectID    = "SPANNER_PROJECT_ID"
	envSpannerInstanceID   = "SPANNER_INSTANCE_ID"
	envSpannerDatabaseID   = "SPANNER_DATABASE_ID"
	envSpannerEmulatorHost = "SPANNER_EMULATOR_HOST"
)

func TestLoadDDL(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	gotDDL, gotProtoDescriptors, err := client.LoadDDL(ctx)
	if err != nil {
		t.Fatalf("failed to load ddl: %v", err)
	}

	wantDDL, err := os.ReadFile("testdata/schema_loaded.sql")
	if err != nil {
		t.Fatalf("failed to read ddl file: %v", err)
	}

	if want, got := string(wantDDL), string(gotDDL); want != got {
		t.Errorf("want: \n%s\n but got: \n%s", want, got)
	}

	// Proto descriptors should be empty for a basic schema
	if gotProtoDescriptors != nil && len(gotProtoDescriptors) > 0 {
		t.Errorf("expected empty proto descriptors for basic schema, got %d bytes", len(gotProtoDescriptors))
	}
}

func TestApplyDDLFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	tests := map[string]struct {
		protoDescriptors []byte
	}{
		"without proto descriptors": {
			protoDescriptors: nil,
		},
		"with empty proto descriptors": {
			protoDescriptors: []byte{},
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			ddl, err := os.ReadFile("testdata/ddl.sql")
			if err != nil {
				t.Fatalf("failed to read ddl file: %v", err)
			}

			client, done := testClientWithDatabase(t, ctx)
			defer done()

			if err := client.ApplyDDLFile(ctx, "testdata/ddl.sql", ddl, test.protoDescriptors); err != nil {
				t.Fatalf("failed to apply ddl file: %v", err)
			}

			ri := client.spannerClient.Single().Query(ctx, spanner.Statement{
				SQL: "SELECT column_name, spanner_type FROM information_schema.columns WHERE table_catalog = '' AND table_name = @table AND column_name = @column",
				Params: map[string]interface{}{
					"table":  singerTable,
					"column": "Foo",
				},
			})
			defer ri.Stop()

			row, err := ri.Next()
			if err == iterator.Done {
				t.Fatalf("failed to get table information: %v", err)
			}

			c := &column{}
			if err := row.ToStruct(c); err != nil {
				t.Fatalf("failed to convert row to struct: %v", err)
			}

			if want, got := "Foo", c.ColumnName; want != got {
				t.Errorf("want %s, but got %s", want, got)
			}

			if want, got := "STRING(MAX)", c.SpannerType; want != got {
				t.Errorf("want %s, but got %s", want, got)
			}
		})
	}
}

func TestApplyDMLFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	tests := map[string]struct {
		partitioned bool
		priority    PriorityType
	}{
		"normal DML and high priority": {
			partitioned: false,
			priority:    PriorityTypeHigh,
		},
		"partitioned DML and high priority": {
			partitioned: true,
			priority:    PriorityTypeHigh,
		},
		"normal DML and medium priority": {
			partitioned: false,
			priority:    PriorityTypeMedium,
		},
		"partitioned DML and low priority": {
			partitioned: true,
			priority:    PriorityTypeLow,
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			key := "1"

			_, err := client.spannerClient.Apply(
				ctx,
				[]*spanner.Mutation{
					spanner.InsertOrUpdate(singerTable, []string{"SingerID", "FirstName"}, []interface{}{key, "Foo"}),
				},
			)
			if err != nil {
				t.Fatalf("failed to apply mutation: %v", err)
			}

			dml, err := os.ReadFile("testdata/dml.sql")
			if err != nil {
				t.Fatalf("failed to read dml file: %v", err)
			}

			n, err := client.ApplyDMLFile(ctx, "testdata/dml.sql", dml, test.partitioned, test.priority)
			if err != nil {
				t.Fatalf("failed to apply dml file: %v", err)
			}

			if want, got := int64(1), n; want != got {
				t.Fatalf("want %d, but got %d", want, got)
			}

			row, err := client.spannerClient.Single().ReadRow(ctx, singerTable, spanner.Key{key}, []string{"FirstName"})
			if err != nil {
				t.Fatalf("failed to read row: %v", err)
			}

			s := &singer{}
			if err := row.ToStruct(s); err != nil {
				t.Fatalf("failed to convert row to struct: %v", err)
			}

			if want, got := "Bar", s.FirstName; want != got {
				t.Errorf("want %s, but got %s", want, got)
			}
		})
	}
}

func TestExecuteMigrations(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	tests := map[string]struct {
		protoDescriptors []byte
	}{
		"without proto descriptors": {
			protoDescriptors: nil,
		},
		"with empty proto descriptors": {
			protoDescriptors: []byte{},
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			client, done := testClientWithDatabase(t, ctx)
			defer done()

			// to ensure partitioned-dml (000003.sql) will be applied correctly, insert a row before migration.
			_, err := client.spannerClient.Apply(
				ctx,
				[]*spanner.Mutation{
					spanner.Insert(singerTable, []string{"SingerID", "FirstName"}, []interface{}{"1", "foo"}),
				},
			)
			if err != nil {
				t.Fatalf("failed to apply mutation: %v", err)
			}

			migrations, err := ReadMigrations(ctx, "testdata/migrations")
			if err != nil {
				t.Fatalf("failed to load migrations: %v", err)
			}

			// only apply 000002.sql by specifying limit 1.
			if err := client.ExecuteMigrations(ctx, migrations, 1, migrationTable, PriorityTypeUnspecified, test.protoDescriptors); err != nil {
				t.Fatalf("failed to execute migration: %v", err)
			}

			// ensure that only 000002.sql has been applied.
			ensureMigrationColumn(t, ctx, client, "LastName", "STRING(MAX)", "YES")
			ensureMigrationVersionRecord(t, ctx, client, 2, false)

			if err := client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, PriorityTypeUnspecified, test.protoDescriptors); err != nil {
				t.Fatalf("failed to execute migration: %v", err)
			}

			// ensure that 000003.sql, 000004.sql and 000005.sql have been applied.
			ensureMigrationColumn(t, ctx, client, "LastName", "STRING(MAX)", "NO")
			ensureMigrationVersionRecord(t, ctx, client, 5, false)

			// ensure that schema is not changed and ExecuteMigrate is safely finished even though no migrations should be applied.
			ensureMigrationColumn(t, ctx, client, "LastName", "STRING(MAX)", "NO")
			ensureMigrationVersionRecord(t, ctx, client, 5, false)
		})
	}
}

func ensureMigrationColumn(t *testing.T, ctx context.Context, client *Client, columnName, spannerType, isNullable string) {
	t.Helper()

	ri := client.spannerClient.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT column_name, spanner_type, is_nullable FROM information_schema.columns WHERE table_catalog = '' AND table_name = @table AND column_name = @column",
		Params: map[string]interface{}{
			"table":  singerTable,
			"column": columnName,
		},
	})
	defer ri.Stop()

	row, err := ri.Next()
	if err == iterator.Done {
		t.Fatalf("failed to get table information: %v", err)
	}

	c := &column{}
	if err := row.ToStruct(c); err != nil {
		t.Fatalf("failed to convert row to struct: %v", err)
	}

	if want, got := spannerType, c.SpannerType; want != got {
		t.Errorf("want %s, but got %s", want, got)
	}

	if want, got := isNullable, c.IsNullable; want != got {
		t.Errorf("want %s, but got %s", want, got)
	}
}

func ensureMigrationVersionRecord(t *testing.T, ctx context.Context, client *Client, version int64, dirty bool) {
	t.Helper()

	row, err := client.spannerClient.Single().ReadRow(ctx, migrationTable, spanner.Key{version}, []string{"Version", "Dirty"})
	if err != nil {
		t.Fatalf("failed to read row: %v", err)
	}

	m := &migration{}
	if err := row.ToStruct(m); err != nil {
		t.Fatalf("failed to convert row to struct: %v", err)
	}

	if want, got := version, m.Version; want != got {
		t.Errorf("want %d, but got %d", want, got)
	}

	if want, got := dirty, m.Dirty; want != got {
		t.Errorf("want %t, but got %t", want, got)
	}
}

func TestGetSchemaMigrationVersion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	version := 1
	dirty := false

	_, err := client.spannerClient.Apply(
		ctx,
		[]*spanner.Mutation{
			spanner.Insert(migrationTable, []string{"Version", "Dirty"}, []interface{}{version, dirty}),
		},
	)
	if err != nil {
		t.Fatalf("failed to apply mutation: %v", err)
	}

	v, d, err := client.GetSchemaMigrationVersion(ctx, migrationTable)
	if err != nil {
		t.Fatalf("failed to get version: %v", err)
	}

	if want, got := uint(version), v; want != got {
		t.Errorf("want %d, but got %d", want, got)
	}

	if want, got := dirty, d; want != got {
		t.Errorf("want %t, but got %t", want, got)
	}
}

func TestSetSchemaMigrationVersion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	version := 1
	dirty := false

	_, err := client.spannerClient.Apply(
		ctx,
		[]*spanner.Mutation{
			spanner.Insert(migrationTable, []string{"Version", "Dirty"}, []interface{}{version, dirty}),
		},
	)
	if err != nil {
		t.Fatalf("failed to apply mutation: %v", err)
	}

	nextVersion := 2
	nextDirty := true

	if err := client.SetSchemaMigrationVersion(ctx, uint(nextVersion), nextDirty, migrationTable); err != nil {
		t.Fatalf("failed to set version: %v", err)
	}

	ensureMigrationVersionRecord(t, ctx, client, int64(nextVersion), nextDirty)
}

func TestExecuteMigrationsResumesCompletedDDLOperation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	if err := client.EnsureMigrationTable(ctx, migrationTable); err != nil {
		t.Fatalf("failed to ensure migration table: %v", err)
	}

	// to ensure partitioned-dml (000003.sql) will be applied correctly, insert a row before migration.
	_, err := client.spannerClient.Apply(
		ctx,
		[]*spanner.Mutation{
			spanner.Insert(singerTable, []string{"SingerID", "FirstName"}, []interface{}{"1", "foo"}),
		},
	)
	if err != nil {
		t.Fatalf("failed to apply mutation: %v", err)
	}

	migrations, err := ReadMigrations(ctx, "testdata/migrations")
	if err != nil {
		t.Fatalf("failed to load migrations: %v", err)
	}

	simulateInterruptedDDLMigration(t, ctx, client, migrations, 2)

	// The dirty version must be resumed via the stored operation ID and the
	// remaining migrations applied as usual.
	if err := client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, PriorityTypeUnspecified, nil); err != nil {
		t.Fatalf("failed to execute migration with resumable operation: %v", err)
	}

	ensureMigrationColumn(t, ctx, client, "LastName", "STRING(MAX)", "NO")

	record := readMigrationRecord(t, ctx, client, 5)
	if record.Dirty {
		t.Errorf("database version must not be dirty after resumed migration")
	}
	if record.OperationID.Valid {
		t.Errorf("OperationID must be cleared after a version is marked clean, but got %q", record.OperationID.StringVal)
	}

	// ensure 000005.sql has been applied after the resumed version.
	if _, err := client.spannerClient.Single().ReadRow(ctx, singerTable, spanner.Key{"2"}, []string{"SingerID"}); err != nil {
		t.Errorf("failed to read row inserted by migration after resumed version: %v", err)
	}
}

func TestExecuteMigrationsResumedMigrationCountsTowardLimit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	if err := client.EnsureMigrationTable(ctx, migrationTable); err != nil {
		t.Fatalf("failed to ensure migration table: %v", err)
	}

	migrations, err := ReadMigrations(ctx, "testdata/migrations")
	if err != nil {
		t.Fatalf("failed to load migrations: %v", err)
	}

	simulateInterruptedDDLMigration(t, ctx, client, migrations, 2)

	// The resumed version counts as one applied migration, so limit 1 must
	// stop right after it without applying version 3 and later.
	if err := client.ExecuteMigrations(ctx, migrations, 1, migrationTable, PriorityTypeUnspecified, nil); err != nil {
		t.Fatalf("failed to execute migration with resumable operation: %v", err)
	}

	record := readMigrationRecord(t, ctx, client, 2)
	if record.Dirty {
		t.Errorf("database version must not be dirty after resumed migration")
	}

	// version 4 must not have been applied.
	ensureMigrationColumn(t, ctx, client, "LastName", "STRING(MAX)", "YES")
}

func TestExecuteMigrationsDirtyWithoutOperationID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	tests := map[string]struct {
		ensureTable bool
	}{
		"table with OperationID column":    {ensureTable: true},
		"legacy table without OperationID": {ensureTable: false},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			client, done := testClientWithDatabase(t, ctx)
			defer done()

			if test.ensureTable {
				if err := client.EnsureMigrationTable(ctx, migrationTable); err != nil {
					t.Fatalf("failed to ensure migration table: %v", err)
				}
			}

			_, err := client.spannerClient.Apply(
				ctx,
				[]*spanner.Mutation{
					spanner.Insert(migrationTable, []string{"Version", "Dirty"}, []interface{}{2, true}),
				},
			)
			if err != nil {
				t.Fatalf("failed to apply mutation: %v", err)
			}

			migrations, err := ReadMigrations(ctx, "testdata/migrations")
			if err != nil {
				t.Fatalf("failed to load migrations: %v", err)
			}

			err = client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, PriorityTypeUnspecified, nil)
			var se *Error
			if !errors.As(err, &se) || se.Code != ErrorCodeMigrationVersionDirty {
				t.Fatalf("want migration version dirty error, but got: %v", err)
			}
		})
	}
}

func TestExecuteMigrationsDirtyWithUnknownOperationID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	if err := client.EnsureMigrationTable(ctx, migrationTable); err != nil {
		t.Fatalf("failed to ensure migration table: %v", err)
	}

	operationID := client.config.URL() + "/operations/wrenchdoesnotexist"
	_, err := client.spannerClient.Apply(
		ctx,
		[]*spanner.Mutation{
			spanner.Insert(migrationTable, []string{"Version", "Dirty", "OperationID"}, []interface{}{2, true, operationID}),
		},
	)
	if err != nil {
		t.Fatalf("failed to apply mutation: %v", err)
	}

	migrations, err := ReadMigrations(ctx, "testdata/migrations")
	if err != nil {
		t.Fatalf("failed to load migrations: %v", err)
	}

	err = client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, PriorityTypeUnspecified, nil)
	var se *Error
	if !errors.As(err, &se) || se.Code != ErrorCodeWaitOperation {
		t.Fatalf("want wait operation error, but got: %v", err)
	}

	// The version must remain dirty and keep the operation ID for inspection.
	record := readMigrationRecord(t, ctx, client, 2)
	if !record.Dirty {
		t.Errorf("database version must remain dirty when the operation cannot be found")
	}
	if want, got := operationID, record.OperationID.StringVal; want != got {
		t.Errorf("want operation ID %q, but got %q", want, got)
	}
}

func TestExecuteMigrationsStoresOperationIDForFailedDDL(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	if err := client.EnsureMigrationTable(ctx, migrationTable); err != nil {
		t.Fatalf("failed to ensure migration table: %v", err)
	}

	// Add a nullable column and a row violating the NOT NULL constraint
	// applied below, so the DDL operation starts fine but fails while wrench
	// waits for its completion.
	if err := client.ApplyDDL(ctx, []string{"ALTER TABLE Singers ADD COLUMN LastName STRING(MAX)"}, nil); err != nil {
		t.Fatalf("failed to apply ddl: %v", err)
	}
	_, err := client.spannerClient.Apply(
		ctx,
		[]*spanner.Mutation{
			spanner.Insert(singerTable, []string{"SingerID", "FirstName"}, []interface{}{"1", "foo"}),
		},
	)
	if err != nil {
		t.Fatalf("failed to apply mutation: %v", err)
	}

	migrations := Migrations{
		{
			Version:    2,
			Statements: []string{"ALTER TABLE Singers ALTER COLUMN LastName STRING(MAX) NOT NULL"},
			kind:       statementKindDDL,
		},
	}

	if err := client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, PriorityTypeUnspecified, nil); err == nil {
		t.Fatal("migration with failing DDL operation must return an error")
	}

	// The started operation ID must have been recorded with the dirty flag so
	// a later run can report why the version is dirty.
	record := readMigrationRecord(t, ctx, client, 2)
	if !record.Dirty {
		t.Errorf("database version must be dirty after failed migration")
	}
	if !record.OperationID.Valid || !strings.Contains(record.OperationID.StringVal, "/operations/") {
		t.Fatalf("want a stored DDL operation ID, but got %q", record.OperationID.StringVal)
	}

	// Re-running keeps failing because the stored operation itself failed, and
	// the version stays dirty for manual repair.
	err = client.ExecuteMigrations(ctx, migrations, len(migrations), migrationTable, PriorityTypeUnspecified, nil)
	var se *Error
	if !errors.As(err, &se) || se.Code != ErrorCodeWaitOperation {
		t.Fatalf("want wait operation error, but got: %v", err)
	}
	record = readMigrationRecord(t, ctx, client, 2)
	if !record.Dirty {
		t.Errorf("database version must remain dirty when the stored operation failed")
	}
}

func TestEnsureMigrationTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, done := testClientWithDatabase(t, ctx)
	defer done()

	tests := map[string]struct {
		table string
	}{
		"table already exists": {table: migrationTable},
		"table does not exist": {table: "SchemaMigrations2"},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			if err := client.EnsureMigrationTable(ctx, test.table); err != nil {
				t.Fatalf("failed to ensure migration table: %v", err)
			}

			ri := client.spannerClient.Single().Query(ctx, spanner.Statement{
				SQL: "SELECT table_name FROM information_schema.tables WHERE table_catalog = '' AND table_name = @table",
				Params: map[string]interface{}{
					"table": test.table,
				},
			})
			defer ri.Stop()

			row, err := ri.Next()
			if err == iterator.Done {
				t.Fatalf("failed to get table information: %v", err)
			}

			ta := &table{}
			if err := row.ToStruct(ta); err != nil {
				t.Fatalf("failed to convert row to struct: %v", err)
			}

			if want, got := test.table, ta.TableName; want != got {
				t.Errorf("want %s, but got %s", want, got)
			}

			// Both fresh and pre-existing tables must end up with the
			// OperationID column used to resume interrupted DDL migrations.
			ensureTableColumn(t, ctx, client, test.table, "OperationID")
		})
	}
}

func ensureTableColumn(t *testing.T, ctx context.Context, client *Client, tableName, columnName string) {
	t.Helper()

	ri := client.spannerClient.Single().Query(ctx, spanner.Statement{
		SQL: "SELECT column_name FROM information_schema.columns WHERE table_catalog = '' AND table_schema = '' AND table_name = @table AND column_name = @column",
		Params: map[string]interface{}{
			"table":  tableName,
			"column": columnName,
		},
	})
	defer ri.Stop()

	if _, err := ri.Next(); err != nil {
		if errors.Is(err, iterator.Done) {
			t.Errorf("table %s must have column %s", tableName, columnName)
			return
		}
		t.Fatalf("failed to get column information: %v", err)
	}
}

// simulateInterruptedDDLMigration reproduces the state left behind by a
// wrench run that was killed while waiting for the DDL operation of the given
// migration version: the operation was started on Spanner and its ID
// recorded, but the version was never marked clean.
func simulateInterruptedDDLMigration(t *testing.T, ctx context.Context, client *Client, migrations Migrations, version uint) {
	t.Helper()

	var target *Migration
	for _, m := range migrations {
		if m.Version == version {
			target = m
		}
	}
	if target == nil {
		t.Fatalf("migrations must contain version %d", version)
	}

	op, err := client.spannerAdminClient.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
		Database:   client.config.URL(),
		Statements: target.Statements,
	})
	if err != nil {
		t.Fatalf("failed to start DDL operation: %v", err)
	}
	if err := op.Wait(ctx); err != nil {
		t.Fatalf("failed to wait for DDL operation: %v", err)
	}

	_, err = client.spannerClient.Apply(
		ctx,
		[]*spanner.Mutation{
			spanner.Insert(migrationTable, []string{"Version", "Dirty", "OperationID"}, []interface{}{int64(version), true, op.Name()}),
		},
	)
	if err != nil {
		t.Fatalf("failed to apply mutation: %v", err)
	}
}

func readMigrationRecord(t *testing.T, ctx context.Context, client *Client, version int64) *migrationRecord {
	t.Helper()

	row, err := client.spannerClient.Single().ReadRow(ctx, migrationTable, spanner.Key{version}, []string{"Version", "Dirty", "OperationID"})
	if err != nil {
		t.Fatalf("failed to read migration record: %v", err)
	}

	record := &migrationRecord{}
	if err := row.ToStruct(record); err != nil {
		t.Fatalf("failed to convert row to struct: %v", err)
	}

	return record
}

func TestPriorityPBOf(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		priority PriorityType
		want     sppb.RequestOptions_Priority
	}{
		"priority high": {
			priority: PriorityTypeHigh,
			want:     sppb.RequestOptions_PRIORITY_HIGH,
		},
		"priority midium": {
			priority: PriorityTypeMedium,
			want:     sppb.RequestOptions_PRIORITY_MEDIUM,
		},
		"priority low": {
			priority: PriorityTypeLow,
			want:     sppb.RequestOptions_PRIORITY_LOW,
		},
		"priority unspecified": {
			priority: PriorityTypeUnspecified,
			want:     sppb.RequestOptions_PRIORITY_UNSPECIFIED,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			got := priorityPBOf(test.priority)
			if got != test.want {
				t.Fatalf("want %s, but got %s", test.want, got)
			}
		})
	}
}

func TestCreateDatabase(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	tests := map[string]struct {
		protoDescriptors []byte
	}{
		"without proto descriptors": {
			protoDescriptors: nil,
		},
		"with empty proto descriptors": {
			protoDescriptors: []byte{},
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			if v := os.Getenv(envSpannerEmulatorHost); v == "" {
				t.Fatal("test must use spanner emulator")
			}

			project := os.Getenv(envSpannerProjectID)
			if project == "" {
				t.Fatalf("must set %s", envSpannerProjectID)
			}

			instance := os.Getenv(envSpannerInstanceID)
			if instance == "" {
				t.Fatalf("must set %s", envSpannerInstanceID)
			}

			id := uuid.New()
			database := fmt.Sprintf("test-%s", id.String()[:18])
			t.Logf("database %v\n", database)

			config := &Config{
				Project:  project,
				Instance: instance,
				Database: database,
			}

			client, err := NewClient(ctx, config)
			if err != nil {
				t.Fatalf("failed to create spanner client: %v", err)
			}

			ddl, err := os.ReadFile("testdata/schema.sql")
			if err != nil {
				t.Fatalf("failed to read schema file: %v", err)
			}

			if err := client.CreateDatabase(ctx, "testdata/schema.sql", ddl, test.protoDescriptors); err != nil {
				t.Fatalf("failed to create database: %v", err)
			}

			// Verify database was created successfully by checking if we can connect
			client.Close()
			client, err = NewClient(ctx, config)
			if err != nil {
				t.Fatalf("failed to reconnect to created database: %v", err)
			}

			// Verify tables were created
			ri := client.spannerClient.Single().Query(ctx, spanner.Statement{
				SQL: "SELECT table_name FROM information_schema.tables WHERE table_catalog = '' AND table_name = @table",
				Params: map[string]interface{}{
					"table": singerTable,
				},
			})
			defer ri.Stop()

			row, err := ri.Next()
			if err == iterator.Done {
				t.Fatalf("failed to find expected table: %v", err)
			}

			ta := &table{}
			if err := row.ToStruct(ta); err != nil {
				t.Fatalf("failed to convert row to struct: %v", err)
			}

			if want, got := singerTable, ta.TableName; want != got {
				t.Errorf("want %s, but got %s", want, got)
			}

			// Clean up
			client.Close()
		})
	}
}

func testClientWithDatabase(t *testing.T, ctx context.Context) (*Client, func()) {
	t.Helper()

	if v := os.Getenv(envSpannerEmulatorHost); v == "" {
		t.Fatal("test must use spanner emulator")
	}

	project := os.Getenv(envSpannerProjectID)
	if project == "" {
		t.Fatalf("must set %s", envSpannerProjectID)
	}

	instance := os.Getenv(envSpannerInstanceID)
	if instance == "" {
		t.Fatalf("must set %s", envSpannerInstanceID)
	}

	id := uuid.New()
	database := fmt.Sprintf("test-%s", id.String()[:18])
	t.Logf("database %v\n", database)

	config := &Config{
		Project:  project,
		Instance: instance,
		Database: database,
	}

	client, err := NewClient(ctx, config)
	if err != nil {
		t.Fatalf("failed to create spanner client: %v", err)
	}

	ddl, err := os.ReadFile("testdata/schema.sql")
	if err != nil {
		t.Fatalf("failed to read schema file: %v", err)
	}

	if err := client.CreateDatabase(ctx, "testdata/schema.sql", ddl, nil); err != nil {
		t.Fatalf("failed to create database: %v", err)
	}

	// Spanner emulator is unstable when using a connection before creating a database.
	// So recreate a wrench client for reconnecting the emulator.
	client.Close()
	client, err = NewClient(ctx, config)
	if err != nil {
		t.Fatalf("failed to create spanner client: %v", err)
	}

	return client, func() {
		defer client.Close()

		if err := client.DropDatabase(ctx); err != nil {
			t.Fatalf("failed to delete database: %v", err)
		}
	}
}
