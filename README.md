# best-raw-go-sqlite

Port Go yang apple-to-apple dari `best-raw-sqlite` (Rust):
`src/bin/axum_write_cmp.rs` → `cmd/bench`,
`src/bin/axum_mixed_cmp.rs` → `cmd/mixed`.

Stack: `chi` + `sqlc` + `mattn/go-sqlite3` (C SQLite, setara `rusqlite`).
Beban, tabel, PRAGMA, dan metodologi load sama persis dengan Rust.

## Cara baca angka

- **rps** = request per detik. Lebih tinggi lebih baik.
- **p50/p95/max** = latensi per-request sisi klien.
- **pool=8** = 8 koneksi DB berbagi beban.
- **single-writer** = handler kirim kerja via chan (cap 2048) ke 1 writer goroutine.
  Handler tidak pernah menyentuh DB. Writer 1x pakai prepared statement di luar loop.

## Hasil write murni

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

## Hasil mixed read-write

Beban: 4000 req (3000R + 1000W, interleave 75/25), 100 konkuren, seed 20k rows.
Satu tabel `items`, satu file DB per pola (WAL: reader tidak diblokir writer).

```sh
go run ./cmd/mixed
# server: 3501 pool-only, 3502 hybrid
```

| Pola | Total | Read p95/max | Write p95/max |
|---|---|---|---|
| Go sqlite pool-only (R pool=8, W pool=8) | ~37-38k rps | 6-7ms / 17-23ms | 8-9ms / 41-86ms |
| Go sqlite hybrid (R pool=8, W single-writer) | ~55-58k rps | 2-3ms / 5-7ms | 5ms / 7-8ms |
| Rust sqlite all-pool (referensi) | ~39-44k rps | 5-6ms / 10-12ms | 6-7ms / 62-67ms |
| Rust sqlite hybrid (referensi) | ~97-108k rps | 1ms / 2-3ms | 1ms / 2ms |
| Rust postgres pool=8 (referensi) | ~29k rps | 3-5ms / 12ms | 3-5ms / 11-12ms |

Angka Rust dari `../best-raw-sqlite/README.md` §7.

Takeaway:

- Pool-only Go ≈ pool Rust (37-38k vs 39-44k). Apple-to-apple valid.
- Hybrid Go ~1.5x pool-only, write max collapse 86ms → 8ms. Pola sama dengan Rust.
- Hybrid absolut masih ~1.8x di bawah Rust (55-58k vs 97-108k).
  Kemungkinan sisa overhead `net/http` + `database/sql` per-request di 3000 read,
  bukan pola arsitekturnya — write murni (§6) gap-nya cuma ~1.3x.

## Driver: mattn vs modernc (diukur, kode 100% sama)

Varian `modernc.org/sqlite v1.64.0` dijalankan dengan kode bench yang identik
(hanya nama driver + import yang diganti), back-to-back di mesin yang sama:

| Beban | modernc pool | mattn pool | modernc single/hybrid | mattn single/hybrid |
|---|---|---|---|---|
| Write 1x | ~12-16.7k rps | ~9.7-16.4k rps | ~45-47.6k rps | ~43-45k rps |
| Write 5x | ~12.5-18k rps | ~11-17k rps | ~38-40k rps | ~38-41.7k rps |
| Mixed 75/25 | ~33.6-40.8k rps | ~36k rps | ~52.6-54.8k rps | ~55.6k rps |

Takeaway: **driver hampir tidak pengaruh (±10-15%, dalam noise run-to-run).**
Lompatan 9.5k → 45k rps tempo hari murni dari hapus FTS + true single-writer +
prepared statement — bukan dari ganti driver. `mattn` tetap dipakai di repo ini
agar engine-nya sama persis dengan Rust (`rusqlite` = C SQLite), tapi untuk
`fondasi` (yang pakai `modernc` demi cross-compile tanpa CGO) kabar baiknya:
tidak ada penalti kecepatan yang berarti di beban ini.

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
schema.sql            # pool_items, pool_items5, items (tanpa FTS)
queries.sql           # CreatePoolItem (:one), CreatePoolItem5 (:exec),
                      # GetItem (:one), CreateItem (:one)
gen/                  # hasil sqlc generate (dipakai jalur pool/read)
cmd/bench/main.go     # 4 server chi + 2 writer goroutine + loader built-in (§6)
cmd/mixed/main.go     # 2 server chi (pool-only, hybrid) + loader mixed built-in (§7)
```

## Running

```sh
# butuh CGO + gcc (mattn/go-sqlite3)
go run ./cmd/bench   # §6 write murni
go run ./cmd/mixed   # §7 mixed 75/25
```

## Keterbatasan

- Angka absolut hanya berlaku di mesin ini. Yang transferable: rasio single vs pool.
- Tidak ada Postgres di bench Go. Untuk Postgres lihat angka Rust:
  write ~18-21k rps (1x), ~9-11k rps (5x); mixed ~29k rps.
