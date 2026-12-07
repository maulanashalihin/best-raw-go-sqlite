# best-raw-go-sqlite

Port Go yang apple-to-apple dari `best-raw-sqlite/src/bin/axum_write_cmp.rs` (Rust).

Stack: `chi` + `sqlc` + `mattn/go-sqlite3` (C SQLite, setara `rusqlite`).
Beban, tabel, PRAGMA, dan metodologi load sama persis dengan Rust.

## Cara baca angka

- **rps** = request per detik. Lebih tinggi lebih baik.
- **p50/p95/max** = latensi per-request sisi klien.
- **pool=8** = 8 koneksi DB berbagi beban.
- **single-writer** = handler kirim kerja via chan (cap 2048) ke 1 writer goroutine.
  Handler tidak pernah menyentuh DB. Writer 1x pakai prepared statement di luar loop.

## Hasil

Mesin: Mac aarch64, SSD APFS. Beban: 1000 req, 100 konkuren.

```sh
go run ./cmd/bench
# server: 3401 pool-1x, 3402 single-1x, 3403 pool-5x, 3404 single-5x
```

| Pola | 1 INSERT/req | 5x INSERT dalam 1 tx/req |
|---|---|---|
| Go sqlite pool=8 | ~10.6-11.6k rps, p50 3ms, max 74-93ms | ~10-16k rps, p50 2-3ms, max 61-92ms |
| Go sqlite single-writer | ~35-38k rps, p50 2ms, max 5-7ms | ~35-38k rps, p50 2ms, max 4-5ms |
| Rust sqlite pool=8 (referensi) | ~14-21k rps, max 43-68ms | ~15-23k rps, max 43-62ms |
| Rust sqlite single-writer (referensi) | ~52-58k rps, max 2-5ms | ~34-55k rps, max 2-15ms |

Angka Rust dari `../best-raw-sqlite/README.md` §6.

Takeaway:

- Single ~3.2-3.5x pool di Go, max latency collapse 90ms → 5ms. Pola sama dengan Rust (~2.5-3x).
- Gap absolut tinggal ~1.3x vs Rust (dulu ~5-6x saat masih pakai FTS + `modernc` + `MaxOpenConns(1)`).
  Sisa gap wajar: overhead `net/http` + `database/sql` vs Axum + r2d2.

## Kenapa dulu tidak fair (sudah diperbaiki)

1. Skema lama `notes` + FTS5 + 3 trigger: tiap INSERT = 2x tulis + tokenize.
   Sekarang `schema.sql`: `pool_items` / `pool_items5` polos, sama dengan Rust.
2. `mode=single` lama cuma `MaxOpenConns(1)` — masih lewat mutex pool + parse SQL per-request.
   Sekarang `cmd/bench/main.go:103-142`: writer goroutine + chan + prepared statement, sama dengan `spawn_single_writer` Rust.
3. Driver lama `modernc.org/sqlite` (murni Go). Sekarang `mattn/go-sqlite3` (C SQLite).

## PRAGMA (sama dengan Rust)

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;
PRAGMA cache_size = -64000;
PRAGMA temp_store = MEMORY;
PRAGMA mmap_size = 268435456;
PRAGMA foreign_keys = ON;
```

Tiap koneksi pool di-init satu-satu di `cmd/bench/main.go:56-87`
(setara `SqliteConnectionManager::with_init`).

## Layout

```
schema.sql            # pool_items, pool_items5 (tanpa FTS)
queries.sql           # CreatePoolItem (:one, RETURNING id), CreatePoolItem5 (:exec)
gen/                  # hasil sqlc generate (dipakai jalur pool)
cmd/bench/main.go     # 4 server chi + 2 writer goroutine + loader built-in
```

## Running

```sh
# butuh CGO + gcc (mattn/go-sqlite3)
go run ./cmd/bench
```

## Keterbatasan

- Angka absolut hanya berlaku di mesin ini. Yang transferable: rasio single vs pool.
- Tidak ada Postgres di bench Go. Untuk Postgres lihat angka Rust: ~18-21k rps (1x), ~9-11k rps (5x).
