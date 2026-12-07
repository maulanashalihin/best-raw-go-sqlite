// Apple-to-apple dengan best-raw-sqlite/src/bin/axum_mixed_cmp.rs.
//
// Mixed read+write 75% read / 25% write: 4000 req (3000R+1000W),
// 100 konkuren, 20k seeded rows — pola HTTP nyata.
//
//	Hybrid = READ via pool=8 + WRITE via single-writer goroutine (chan cap 4096).
//	         Sama-sama SATU file DB (WAL: reader tidak diblokir writer).
//	Pool-only (baseline) = R+W via pool=8, satu file DB sendiri.
//
// Server: 3501 pool-only, 3502 hybrid.
// Loader built-in, interleave deterministik sama dengan Rust
// (i%4==3 => write; read id = (ri*7919 % 20000)+1; write body w-{i}).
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
	conc      = 100
	seedRows  = 20000
	readReqs  = 3000
	writeReqs = 1000
)

const pragmas = `PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000; PRAGMA cache_size=-64000;
PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;
PRAGMA foreign_keys=ON;`

func execPragmas(ctx context.Context, c *sql.Conn) error {
	_, err := c.ExecContext(ctx, pragmas)
	return err
}

func sqlitePool(path string) *sql.DB {
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		log.Fatal(err)
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)
	ctx := context.Background()
	conns := make([]*sql.Conn, 0, 8)
	for i := 0; i < 8; i++ {
		c, err := db.Conn(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if err := execPragmas(ctx, c); err != nil {
			log.Fatal(err)
		}
		if _, err := c.ExecContext(ctx,
			`CREATE TABLE IF NOT EXISTS items(id INTEGER PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)`); err != nil {
			log.Fatal(err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		c.Close()
	}
	if err := db.Ping(); err != nil {
		log.Fatal(err)
	}
	return db
}

func seedSQLite(db *sql.DB) {
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		log.Fatal(err)
	}
	q := bgen.New(tx)
	// sqlc tidak generate bulk insert; pakai Exec langsung dalam 1 tx (kaya Rust seed).
	for i := int64(0); i < seedRows; i++ {
		if _, err := tx.ExecContext(ctx, `INSERT INTO items(name, val) VALUES (?, ?)`,
			fmt.Sprintf("seed-%d", i), i%100); err != nil {
			_ = tx.Rollback()
			log.Fatal(err)
		}
		_ = q // q dipakai handler; seed via Exec agar 1 round-trip per row dalam tx
	}
	if err := tx.Commit(); err != nil {
		log.Fatal(err)
	}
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

// Satu-satunya pemilik koneksi tulis. Serial FIFO + prepared stmt di luar loop.
func spawnWriter(path string, cap int) chan<- writeCmd {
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
		stmt, err := conn.PrepareContext(ctx,
			`INSERT INTO items(name, val) VALUES (?, ?) RETURNING id`)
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

// ================= handlers =================

func poolReadHandler(q *bgen.Queries) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.URL.Query().Get("id"), 10, 64)
		if err != nil || id < 1 {
			http.Error(w, "bad id", 400)
			return
		}
		row, err := q.GetItem(r.Context(), id)
		if err != nil {
			http.Error(w, "not found", 404)
			return
		}
		_, _ = w.Write([]byte(fmt.Sprintf("%s:%d", row.Name, row.Val)))
	}
}

func poolWriteHandler(q *bgen.Queries) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		id, err := q.CreateItem(r.Context(), bgen.CreateItemParams{Name: string(body), Val: 1})
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		_, _ = w.Write([]byte(strconv.FormatInt(id, 10)))
	}
}

func hybridWriteHandler(ch chan<- writeCmd) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		reply := make(chan writeRes, 1)
		select {
		case ch <- writeCmd{body: string(body), reply: reply}:
		default:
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

// ================= mixed load (metodologi = Rust mixed_load) =================

type req struct {
	url    string
	isRead bool
}

type res struct {
	totalMs int64
	ok      int
	err     int
	p50     int64
	p95     int64
	max     int64
}

func stats(l []int64, totalMs int64, ok, err int) res {
	sort.Slice(l, func(a, b int) bool { return l[a] < l[b] })
	return res{
		totalMs: totalMs, ok: ok, err: err,
		p50: l[len(l)/2],
		p95: l[len(l)*95/100],
		max: l[len(l)-1],
	}
}

type mixed struct {
	all   res
	read  res
	write res
}

func mixedLoad(urls []req) mixed {
	n := len(urls)
	client := &http.Client{Timeout: 30 * time.Second}
	sem := make(chan struct{}, conc)
	var wg sync.WaitGroup
	var mu sync.Mutex
	lAll := make([]int64, 0, n)
	lR := make([]int64, 0, readReqs)
	lW := make([]int64, 0, writeReqs)
	ok, ferr, rok, rer, wok, wer := 0, 0, 0, 0, 0, 0
	t0 := time.Now()
	for i, u := range urls {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, u req) {
			defer wg.Done()
			defer func() { <-sem }()
			t1 := time.Now()
			var resp *http.Response
			var err error
			if u.isRead {
				resp, err = client.Get(u.url)
			} else {
				resp, err = client.Post(u.url, "text/plain",
					strings.NewReader(fmt.Sprintf("w-%d", i)))
			}
			ms := time.Since(t1).Milliseconds()
			good := err == nil && resp != nil && resp.StatusCode < 300
			if resp != nil {
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			mu.Lock()
			lAll = append(lAll, ms)
			if good {
				ok++
			} else {
				ferr++
			}
			if u.isRead {
				lR = append(lR, ms)
				if good {
					rok++
				} else {
					rer++
				}
			} else {
				lW = append(lW, ms)
				if good {
					wok++
				} else {
					wer++
				}
			}
			mu.Unlock()
		}(i, u)
	}
	wg.Wait()
	total := time.Since(t0).Milliseconds()
	return mixed{
		all:   stats(lAll, total, ok, ferr),
		read:  stats(lR, total, rok, rer),
		write: stats(lW, total, wok, wer),
	}
}

func show(name string, m mixed, n int) {
	rps := float64(n) / (float64(max64(m.all.totalMs, 1)) / 1000.0)
	fmt.Printf("%s\n  ALL   total %d ms | %.0f req/s | ok=%d err=%d | p50=%dms p95=%dms max=%dms\n  READ  ok=%d err=%d | p50=%dms p95=%dms max=%dms\n  WRITE ok=%d err=%d | p50=%dms p95=%dms max=%dms\n",
		name, m.all.totalMs, rps, m.all.ok, m.all.err, m.all.p50, m.all.p95, m.all.max,
		m.read.ok, m.read.err, m.read.p50, m.read.p95, m.read.max,
		m.write.ok, m.write.err, m.write.p50, m.write.p95, m.write.max)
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

// build: interleave deterministik 75% read / 25% write, sama dengan Rust.
func build(base string) []req {
	v := make([]req, 0, readReqs+writeReqs)
	ri, wi := 0, 0
	for i := 0; i < readReqs+writeReqs; i++ {
		if i%4 == 3 && wi < writeReqs {
			v = append(v, req{url: base + "/w"})
			wi++
		} else if ri < readReqs {
			v = append(v, req{url: fmt.Sprintf("%s/r?id=%d", base, (int64(ri)*7919%seedRows)+1), isRead: true})
			ri++
		} else {
			v = append(v, req{url: base + "/w"})
			wi++
		}
	}
	return v
}

func main() {
	for _, f := range []string{
		"/tmp/go_mix_pool.db", "/tmp/go_mix_pool.db-wal", "/tmp/go_mix_pool.db-shm",
		"/tmp/go_mix_hybrid.db", "/tmp/go_mix_hybrid.db-wal", "/tmp/go_mix_hybrid.db-shm",
	} {
		_ = os.Remove(f)
	}

	// ---- pool-only: R+W via pool=8, satu file ----
	poolOnly := sqlitePool("/tmp/go_mix_pool.db")
	defer poolOnly.Close()
	seedSQLite(poolOnly)
	qPool := bgen.New(poolOnly)
	rPool := chi.NewRouter()
	rPool.Get("/r", poolReadHandler(qPool))
	rPool.Post("/w", poolWriteHandler(qPool))
	serve("127.0.0.1:3501", rPool)

	// ---- hybrid: R via pool=8, W via single-writer, SATU file ----
	readPool := sqlitePool("/tmp/go_mix_hybrid.db")
	defer readPool.Close()
	seedSQLite(readPool)
	writeTx := spawnWriter("/tmp/go_mix_hybrid.db", 4096)
	qHybrid := bgen.New(readPool)
	rHybrid := chi.NewRouter()
	rHybrid.Get("/r", poolReadHandler(qHybrid))
	rHybrid.Post("/w", hybridWriteHandler(writeTx))
	serve("127.0.0.1:3502", rHybrid)

	time.Sleep(500 * time.Millisecond)

	n := readReqs + writeReqs
	fmt.Printf("=== MIXED 75%% read / 25%% write: %d req (%dR+%dW), %d konkuren, seed %d ===\n",
		n, readReqs, writeReqs, conc, seedRows)
	show("sqlite pool-only (R pool=8, W pool=8)      ", mixedLoad(build("http://127.0.0.1:3501")), n)
	show("sqlite hybrid   (R pool=8, W single-writer)", mixedLoad(build("http://127.0.0.1:3502")), n)
}
