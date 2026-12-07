// Apple-to-apple dengan best-raw-sqlite/src/bin/axum_write_cmp.rs.
//
// Beban yang sama: 1 INSERT/request (autocommit, pola HTTP terburuk) +
// ronde 5x INSERT dalam 1 tx/request. Load: 1000 req, 100 konkuren.
// Tabel yang sama: pool_items(id PK, name, val), pool_items5 — polos,
// tanpa FTS/trigger (banding sebelumnya tidak fair: notes + FTS5).
// PRAGMA yang sama: WAL + NORMAL + busy_timeout + cache + temp_store + mmap.
//
//	Pola pool:   chi + sqlc lewat pool 8 (tiap request prepare+query, kaya Rust pool)
//	Pola single: handler -> chan (cap 2048) -> 1 writer goroutine -> SQLite.
//	             Handler tidak pernah menyentuh DB, nunggu reply chan.
//	             Writer 1x pakai prepared statement di luar loop (kaya Rust).
//
// Server: 3401 pool-1x, 3402 single-1x, 3403 pool-5x, 3404 single-5x.
// Loader built-in, metodologi sama dengan Rust (semaphore 100, ukur
// latensi per-request client-side, lapor total/rps/p50/p95/max).
package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	_ "github.com/mattn/go-sqlite3"

	bgen "github.com/maulanashalihin/best-raw-go-sqlite/gen"
)

const (
	conc = 100
	reqs = 1000
)

const pragmas = `PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000; PRAGMA cache_size=-64000;
PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;
PRAGMA foreign_keys=ON;`

func execPragmas(ctx context.Context, c *sql.Conn) error {
	_, err := c.ExecContext(ctx, pragmas)
	return err
}

// sqlitePool: pool 8 koneksi, tiap koneksi di-init PRAGMA + tabel.
// Setara SqliteConnectionManager::with_init di Rust.
func sqlitePool(path, table string) *sql.DB {
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		log.Fatal(err)
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)
	ctx := context.Background()
	// Paksa 8 koneksi fisik berbeda, init satu-satu (PRAGMA itu per-connection).
	conns := make([]*sql.Conn, 0, 8)
	for i := 0; i < 8; i++ {
		c, err := db.Conn(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if err := execPragmas(ctx, c); err != nil {
			log.Fatal(err)
		}
		if _, err := c.ExecContext(ctx, fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s(id INTEGER PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)", table)); err != nil {
			log.Fatal(err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		c.Close() // balik ke pool, sudah ter-init
	}
	if err := db.Ping(); err != nil {
		log.Fatal(err)
	}
	return db
}

// ================= single-writer =================

type writeRes struct {
	out string
	err bool
}

type writeCmd struct {
	body  string
	reply chan writeRes
}

// spawnSingleWriter: satu-satunya pemilik koneksi. Serial FIFO, tanpa lock fight.
// Prepared statement di luar loop — sama dengan Rust spawn_single_writer.
func spawnSingleWriter(path, table string, cap int) chan<- writeCmd {
	ch := make(chan writeCmd, cap)
	go func() {
		db, err := sql.Open("sqlite3", path)
		if err != nil {
			log.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		ctx := context.Background()
		conn, err := db.Conn(ctx)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		defer db.Close()
		if err := execPragmas(ctx, conn); err != nil {
			log.Fatal(err)
		}
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s(id INTEGER PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)", table)); err != nil {
			log.Fatal(err)
		}
		stmt, err := conn.PrepareContext(ctx, fmt.Sprintf(
			"INSERT INTO %s(name, val) VALUES (?, ?) RETURNING id", table))
		if err != nil {
			log.Fatal(err)
		}
		defer stmt.Close()
		for cmd := range ch {
			var id int64
			if err := stmt.QueryRowContext(ctx, cmd.body, 1).Scan(&id); err != nil {
				cmd.reply <- writeRes{err: true}
				continue
			}
			cmd.reply <- writeRes{out: strconv.FormatInt(id, 10)}
		}
	}()
	return ch
}

// spawnSingleWriter5: tiap request = 1 tx berisi 5 INSERT. Sama dengan Rust spawn_single_writer5.
func spawnSingleWriter5(path, table string, cap int) chan<- writeCmd {
	ch := make(chan writeCmd, cap)
	go func() {
		db, err := sql.Open("sqlite3", path)
		if err != nil {
			log.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		ctx := context.Background()
		conn, err := db.Conn(ctx)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		defer db.Close()
		if err := execPragmas(ctx, conn); err != nil {
			log.Fatal(err)
		}
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s(id INTEGER PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)", table)); err != nil {
			log.Fatal(err)
		}
		for cmd := range ch {
			tx, err := conn.BeginTx(ctx, nil)
			if err != nil {
				cmd.reply <- writeRes{err: true}
				continue
			}
			ok := true
			for k := 0; k < 5; k++ {
				if _, err := tx.ExecContext(ctx, fmt.Sprintf(
					"INSERT INTO %s(name, val) VALUES (?, ?)", table),
					fmt.Sprintf("%s-%d", cmd.body, k), 1); err != nil {
					ok = false
					break
				}
			}
			if !ok {
				_ = tx.Rollback()
				cmd.reply <- writeRes{err: true}
				continue
			}
			if err := tx.Commit(); err != nil {
				cmd.reply <- writeRes{err: true}
				continue
			}
			cmd.reply <- writeRes{out: "ok"}
		}
	}()
	return ch
}

// ================= handlers =================

func poolWriteHandler(q *bgen.Queries) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		id, err := q.CreatePoolItem(r.Context(), bgen.CreatePoolItemParams{Name: string(body), Val: 1})
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		_, _ = w.Write([]byte(strconv.FormatInt(id, 10)))
	}
}

func poolWrite5Handler(db *sql.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		ctx := r.Context()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		q := bgen.New(tx)
		for k := 0; k < 5; k++ {
			if err := q.CreatePoolItem5(ctx, bgen.CreatePoolItem5Params{
				Name: fmt.Sprintf("%s-%d", string(body), k), Val: 1,
			}); err != nil {
				_ = tx.Rollback()
				http.Error(w, err.Error(), 500)
				return
			}
		}
		if err := tx.Commit(); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}
}

func singleWriteHandler(ch chan<- writeCmd) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		reply := make(chan writeRes, 1)
		select {
		case ch <- writeCmd{body: string(body), reply: reply}:
		default:
			// chan penuh (cap 2048, seharusnya tak terjadi di 100 konkuren)
			ch <- writeCmd{body: string(body), reply: reply}
		}
		res := <-reply
		if res.err {
			http.Error(w, "write failed", 500)
			return
		}
		_, _ = w.Write([]byte(res.out))
	}
}

// ================= load tester (metodologi = Rust load()) =================

type res struct {
	totalMs int64
	ok      int
	err     int
	p50     int64
	p95     int64
	max     int64
}

func load(url string, n int) res {
	client := &http.Client{Timeout: 20 * time.Second}
	sem := make(chan struct{}, conc)
	var wg sync.WaitGroup
	var mu sync.Mutex
	lats := make([]int64, 0, n)
	ok, ferr := 0, 0
	t0 := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			t1 := time.Now()
			// body kecil kaya Rust: format!("n-{i}")
			req, _ := http.NewRequest("POST", url, strings.NewReader(fmt.Sprintf("n-%d", i)))
			resp, err := client.Do(req)
			ms := time.Since(t1).Milliseconds()
			good := err == nil && resp != nil && resp.StatusCode < 300
			if resp != nil {
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			mu.Lock()
			lats = append(lats, ms)
			if good {
				ok++
			} else {
				ferr++
			}
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	total := time.Since(t0).Milliseconds()
	sort.Slice(lats, func(a, b int) bool { return lats[a] < lats[b] })
	return res{
		totalMs: total, ok: ok, err: ferr,
		p50: lats[len(lats)/2],
		p95: lats[len(lats)*95/100],
		max: lats[len(lats)-1],
	}
}

func show(name string, r res, n int) {
	rps := float64(n) / (float64(max64(r.totalMs, 1)) / 1000.0)
	fmt.Printf("%s: total %d ms | %.0f req/s | ok=%d err=%d | p50=%dms p95=%dms max=%dms\n",
		name, r.totalMs, rps, r.ok, r.err, r.p50, r.p95, r.max)
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func serve(addr string, h http.Handler) {
	srv := &http.Server{Addr: addr, Handler: h}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("%s: %v", addr, err)
		}
	}()
}

func main() {
	for _, f := range []string{
		"/tmp/go_cmp_pool.db", "/tmp/go_cmp_pool.db-wal", "/tmp/go_cmp_pool.db-shm",
		"/tmp/go_cmp_pool5.db", "/tmp/go_cmp_pool5.db-wal", "/tmp/go_cmp_pool5.db-shm",
		"/tmp/go_cmp_single.db", "/tmp/go_cmp_single.db-wal", "/tmp/go_cmp_single.db-shm",
		"/tmp/go_cmp_single5.db", "/tmp/go_cmp_single5.db-wal", "/tmp/go_cmp_single5.db-shm",
	} {
		_ = os.Remove(f)
	}

	pool := sqlitePool("/tmp/go_cmp_pool.db", "pool_items")
	defer pool.Close()
	pool5 := sqlitePool("/tmp/go_cmp_pool5.db", "pool_items5")
	defer pool5.Close()

	singleTx := spawnSingleWriter("/tmp/go_cmp_single.db", "pool_items", 2048)
	single5Tx := spawnSingleWriter5("/tmp/go_cmp_single5.db", "pool_items5", 2048)

	rPool := chi.NewRouter()
	rPool.Post("/w", poolWriteHandler(bgen.New(pool)))
	serve("127.0.0.1:3401", rPool)

	rSingle := chi.NewRouter()
	rSingle.Post("/w", singleWriteHandler(singleTx))
	serve("127.0.0.1:3402", rSingle)

	rPool5 := chi.NewRouter()
	rPool5.Post("/w", poolWrite5Handler(pool5))
	serve("127.0.0.1:3403", rPool5)

	rSingle5 := chi.NewRouter()
	rSingle5.Post("/w", singleWriteHandler(single5Tx))
	serve("127.0.0.1:3404", rSingle5)

	time.Sleep(500 * time.Millisecond)

	fmt.Printf("=== WRITE murni: 1 INSERT/request, %d req, %d konkuren ===\n", reqs, conc)
	show("sqlite pool=8       ", load("http://127.0.0.1:3401/w", reqs), reqs)
	show("sqlite single-writer", load("http://127.0.0.1:3402/w", reqs), reqs)

	fmt.Printf("\n=== WRITE batched: 5x INSERT dalam 1 tx/request, %d req, %d konkuren ===\n", reqs, conc)
	show("sqlite pool=8       ", load("http://127.0.0.1:3403/w", reqs), reqs)
	show("sqlite single-writer", load("http://127.0.0.1:3404/w", reqs), reqs)
}
