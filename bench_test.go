package sqlite_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"ella.to/sqlite"
)

func BenchmarkPrepareBind(b *testing.B) {
	ctx := context.Background()
	db, err := sqlite.New(ctx, sqlite.WithFile(filepath.Join(b.TempDir(), "b.db")), sqlite.WithPoolSize(1))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Done()

	now := time.Now()
	blob := []byte("blob")
	b.ReportAllocs()
	for b.Loop() {
		stmt, err := conn.Prepare(ctx, "SELECT ?, ?, ?, ?, ?, ?, ?;", "text", 42, int64(7), 1.5, true, now, blob)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := stmt.Step(); err != nil {
			b.Fatal(err)
		}
		if err := stmt.Reset(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConnTakePut(b *testing.B) {
	ctx := context.Background()
	db, err := sqlite.New(ctx, sqlite.WithMemory(), sqlite.WithPoolSize(1))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	b.ReportAllocs()
	for b.Loop() {
		conn, err := db.Conn(ctx)
		if err != nil {
			b.Fatal(err)
		}
		conn.Done()
	}
}

func BenchmarkLoadJsonStruct(b *testing.B) {
	type item struct {
		Name string   `json:"name"`
		Age  int      `json:"age"`
		Tags []string `json:"tags"`
	}
	ctx := context.Background()
	db, err := sqlite.New(ctx, sqlite.WithMemory(), sqlite.WithPoolSize(1))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Done()
	stmt, err := conn.Prepare(ctx, "SELECT ? AS j;", item{Name: "a name", Age: 30, Tags: []string{"x", "y", "z"}})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := stmt.Step(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := sqlite.LoadJsonStruct[item](stmt, "j"); err != nil {
			b.Fatal(err)
		}
	}
	_ = stmt.Reset()
}

// BenchmarkSave opens and releases a savepoint around nothing.
func BenchmarkSave(b *testing.B) {
	ctx := context.Background()
	db, err := sqlite.New(ctx, sqlite.WithFile(filepath.Join(b.TempDir(), "b.db")), sqlite.WithPoolSize(1))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Done()
	b.ReportAllocs()
	for b.Loop() {
		var err error
		conn.Save()(&err)
		if err != nil {
			b.Fatal(err)
		}
	}
}
