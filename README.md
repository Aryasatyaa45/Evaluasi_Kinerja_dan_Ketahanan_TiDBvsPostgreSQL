# Evaluasi Kinerja dan Ketahanan TiDB versus PostgreSQL

Repositori ini berisi kode, konfigurasi, hasil ringkas, dan artefak audit untuk artikel ilmiah yang membandingkan **TiDB v8.5.2 dengan TiFlash** dan **PostgreSQL 16.15** ketika data historis dimuat secara bertahap melalui *replay* dan layanan kueri analitik berjalan secara konkuren.

Penelitian berfokus pada dua aspek:

1. **Kelengkapan data:** apakah seluruh event berhasil masuk ke tabel target.
2. **Ketahanan layanan kueri:** apakah DBMS tetap melayani kueri tanpa kegagalan ketika *replay* berlangsung.

> **Catatan ruang lingkup:** eksperimen pendahuluan 100.000 event untuk kebutuhan ITERA tidak termasuk dalam hasil formal artikel ini.

## Ringkasan eksperimen

```text
3 cakupan × 2 DBMS × 3 nilai c × 3 nilai k = 54 sel
```

| Cakupan | Periode data | Nilai `c` | Nilai `k` | Jumlah sel |
|---|---|---|---|---:|
| Harian | 1 Januari 2025 | 60; 288; 1.440 | 1; 4; 8 | 18 |
| Mingguan | 1–7 Januari 2025 | 650; 1.300; 1.950 | 1; 4; 8 | 18 |
| Bulanan | Januari 2025 | 2.880; 5.760; 8.640 | 1; 4; 8 | 18 |
| **Total** | — | — | — | **54** |

Keterangan:

- `c` adalah faktor pemampatan waktu *replay*;
- `k` adalah jumlah klien kueri konkuren;
- TiDB dan PostgreSQL dijalankan secara bergiliran pada satu Azure VM;
- TiDB menggunakan jalur TiFlash/MPP pada eksperimen formal;
- PostgreSQL digunakan sebagai baseline *row-store*.

## Tujuan penelitian

Penelitian ini bertujuan mengevaluasi perubahan latensi, keberhasilan layanan kueri, durasi *replay*, dan kelengkapan target pada tiga cakupan data dengan tingkat pemampatan dan konkurensi yang berbeda.

Pertanyaan yang dijawab:

1. Bagaimana kinerja layanan kueri berubah menurut cakupan, `c`, dan `k`?
2. Apakah kedua DBMS dapat menyelesaikan pemuatan data dan tetap melayani kueri?
3. Pada kondisi apa target data tetap lengkap, tetapi layanan kueri mengalami degradasi?

## Data dan praproses

Data bersumber dari dataset **FHVHV 2025** New York City Taxi and Limousine Commission. Data sumber yang memiliki 25 kolom diproyeksikan menjadi skema empat kolom:

| Kolom | Fungsi |
|---|---|
| `trip_id` | ID sintetis untuk keunikan dan pemecah urutan |
| `pickup_zone_id` | Zona penjemputan |
| `event_datetime` | Urutan *replay* dan pengelompokan per jam |
| `request_datetime` | Waktu permintaan paling awal pada agregasi |

Alur praproses:

```text
Parquet sumber
→ validasi nilai wajib
→ proyeksi atribut
→ pembentukan trip_id sintetis
→ pengurutan event_datetime ASC, trip_id ASC
→ pembentukan input harian/mingguan/bulanan
→ pembagian TSV maksimal 10.000 baris
→ manifest dan SHA-256
→ validasi jumlah baris serta rentang waktu
```

| Cakupan | Jumlah event | Jumlah chunk TSV |
|---|---:|---:|
| Harian | 663.563 | 67 |
| Mingguan | 4.235.197 | 424 |
| Bulanan | 20.405.666 | 2.041 |

Data mentah, Parquet, dan TSV lengkap tidak disertakan dalam repositori publik. File manifest dan checksum digunakan untuk mendokumentasikan identitas serta keterlacakan input.

## Metodologi eksperimen

### Replay dan kueri

*Replay* memasukkan event historis secara bertahap sesuai urutan `event_datetime` dan `trip_id`. Pada saat yang sama, satu, empat, atau delapan klien mengirim kueri analitik secara berulang.

Durasi *replay* rencana, durasi aktual, dan keterlambatan dihitung sebagai:

```text
T_rencana = T_periode / c
T_aktual  = t_akhir − t_awal
L_replay  = T_aktual − T_rencana
```

Kueri mengalami **overlap** apabila intervalnya beririsan dengan interval *replay*:

```text
T_overlap = MAX(0, MIN(replay_end, query_end)
                   − MAX(replay_start, query_start))
```

Overlap positif menjadi syarat operasional agar sel benar-benar menguji layanan kueri ketika pemuatan data masih berlangsung.

### Jalur DBMS

Pada TiDB, stack diperiksa, tabel target dibuat terisolasi, dan replika TiFlash harus mencapai `REPLICA_COUNT=1`, `AVAILABLE=1`, `PROGRESS=1`. Jalur TiFlash/MPP diverifikasi melalui *forced-read* dan pemeriksaan rencana kueri.

Pada PostgreSQL 16.15, tabel target dibuat terisolasi dan input yang sama dijalankan dengan konfigurasi cakupan, `c`, `k`, jendela kueri, dan timeout sesuai protokol.

TiDB dan PostgreSQL dijalankan secara **bergiliran**, bukan bersamaan.

### Klasifikasi sel

`PASS` diberikan apabila *replay* selesai, target lengkap, ID unik, rentang event sesuai, tidak ada kueri gagal, overlap teramati, dan replika TiDB memenuhi `1:1:1`.

`VALID_DEGRADED` diberikan apabila data dan *replay* lengkap, tetapi layanan kueri mengalami kegagalan, timeout, replika tidak penuh, atau gangguan jalur analitik. Status ini bukan berarti seluruh data hilang.

## Hasil formal

### Harian

- TiDB: **9/9 `PASS`**, 19.138 kueri berhasil, 0 gagal.
- PostgreSQL: **9/9 `PASS`**, 19.816 kueri berhasil, 0 gagal.
- Total: **18/18 sel `PASS`**.
- TiDB lebih rendah pada sebagian konfigurasi `k=1`; PostgreSQL lebih rendah pada sebagian konfigurasi `k=4` dan `k=8`.

### Mingguan

- TiDB: **9/9 `PASS`**, 10.092 kueri berhasil, 0 gagal.
- PostgreSQL: **9/9 `PASS`**, 9.947 kueri berhasil, 0 gagal.
- Total: **18/18 sel `PASS`**.
- TiDB memiliki median lebih rendah pada lima pasangan konfigurasi, sedangkan PostgreSQL pada empat pasangan.

### Bulanan

- TiDB: 1.081 kueri berhasil dan 20.983 gagal.
- PostgreSQL: 4.115 kueri berhasil dan 0 gagal.
- TiDB: **2 `PASS` dan 7 `VALID_DEGRADED`**.
- PostgreSQL: **9/9 `PASS`**.
- Empat kejadian OOM menyebabkan TiFlash mulai ulang otomatis pada tiga sel TiDB.
- Hanya dua pasangan bulanan yang sama-sama `PASS`, yaitu `c=2.880,k=1` dan `c=2.880,k=4`.

### Rekapitulasi

| Cakupan | TiDB | PostgreSQL | Status keseluruhan |
|---|---:|---:|---|
| Harian | 9 PASS | 9 PASS | 18 PASS |
| Mingguan | 9 PASS | 9 PASS | 18 PASS |
| Bulanan | 2 PASS + 7 VALID_DEGRADED | 9 PASS | 11 PASS + 7 VALID_DEGRADED |
| **Total** | **20 PASS + 7 VALID_DEGRADED** | **27 PASS** | **47 PASS + 7 VALID_DEGRADED** |

## Audit kesetaraan hasil akhir

Audit dilakukan pada **27 pasangan** dengan `c` dan `k` yang sama:

```text
9 pasangan harian
+ 9 pasangan mingguan
+ 9 pasangan bulanan
= 27 pasangan
```

Audit mengagregasikan hasil berdasarkan `pickup_zone_id` dan jam, kemudian membandingkan jumlah baris, total perjalanan, dan SHA-256 hasil kanonis.

Hasil audit:

- Harian: **9/9 pasangan cocok**, 6.049 baris agregat per pasangan, total 663.563 perjalanan.
- Mingguan: **9/9 pasangan cocok**, 42.242 baris agregat per pasangan, total 4.235.197 perjalanan.
- Bulanan: **9/9 pasangan cocok**, 187.020 baris agregat per pasangan, total 20.405.666 perjalanan.

Audit ini membuktikan kesetaraan **snapshot result set agregat pada kondisi akhir**. Audit tidak membuktikan seluruh respons kueri selama *replay* identik atau bahwa perbedaan latensi disebabkan arsitektur saja.

## Batas klaim

Hasil penelitian harus dibaca secara kondisional:

- Penelitian tidak menyatakan TiDB selalu lebih cepat daripada PostgreSQL.
- Hasil berlaku untuk data, workload, konfigurasi, versi software, dan Azure VM yang diuji.
- Ketiga cakupan menggunakan data Januari 2025; hasil tidak otomatis berlaku untuk seluruh tahun 2025.
- TiDB dan PostgreSQL tidak dijalankan bersamaan; perbandingan dilakukan bergiliran.
- Tidak ada ulangan independen penuh pada setiap sel.
- Resource mesin, karakteristik TiFlash, cache, dan urutan pelaksanaan dapat memengaruhi hasil.
- Audit 27 pasangan hanya membandingkan snapshot akhir agregat, bukan seluruh respons dinamis saat *replay*.
- Empat kejadian OOM mendukung adanya tekanan resource pada beberapa sel, tetapi tidak membuktikan semua kegagalan memiliki satu penyebab.
- Hasil bulanan TiDB yang `VALID_DEGRADED` tetap dilaporkan dan tidak dipromosikan menjadi `PASS`.

## Struktur repositori publik

```text
.
├── README.md
├── LICENSE
├── .gitignore
├── results/
│   ├── daily/
│   ├── weekly/
│   └── monthly/
├── audits/
│   ├── daily/
│   ├── weekly/
│   └── monthly/
├── src/
│   ├── replay/
│   ├── query/
│   ├── audit/
│   └── preprocessing/
├── configs/
│   ├── tidb/
│   └── postgresql/
└── manifests/
    ├── input-manifest.json
    └── checksums.sha256
```

### Fungsi direktori

- `results/`: ringkasan hasil, status sel, metrik, dan validasi formal.
- `audits/`: kode serta keluaran audit kesetaraan snapshot akhir.
- `src/replay/`: runner pemuatan event historis.
- `src/query/`: klien kueri dan pencatatan latensi/error.
- `src/audit/`: pemeriksaan target, checksum, dan result set.
- `src/preprocessing/`: proyeksi kolom, pengurutan, pembentukan TSV, dan manifest.
- `configs/`: Compose dan konfigurasi non-rahasia untuk TiDB serta PostgreSQL.
- `manifests/`: identitas input, jumlah baris, rentang waktu, dan checksum.

Arsip backup, snapshot database, data mentah, Parquet, TSV lengkap, `raw` berukuran besar, `__pycache__`, kredensial, dan file eksperimen sementara tidak termasuk dalam repositori publik.

## Reproduksi

### Prasyarat

- Linux atau lingkungan yang kompatibel dengan Docker Compose;
- Docker Engine dan Docker Compose;
- Python 3.12 atau versi kompatibel dengan skrip yang digunakan;
- TiDB v8.5.2 dan PostgreSQL 16.15;
- input FHVHV yang sah dari sumber resmi;
- ruang penyimpanan dan RAM yang memadai untuk cakupan yang dipilih.

### Urutan umum

1. Siapkan input sesuai skema empat kolom.
2. Jalankan validasi jumlah baris, rentang waktu, keunikan ID, manifest, dan SHA-256.
3. Siapkan salah satu DBMS menggunakan konfigurasi pada `configs/`.
4. Jalankan *replay* sesuai cakupan, `c`, dan `k`.
5. Jalankan klien kueri selama jendela pengamatan.
6. Simpan `STATUS`, ringkasan kueri, log, konfigurasi, dan validasi target.
7. Jalankan audit result set jika pasangan DBMS tersedia.
8. Catat resource dan status container sebelum serta sesudah setiap sel.

Contoh pemeriksaan sintaks Python:

```bash
python -m py_compile src/replay/*.py src/query/*.py src/audit/*.py src/preprocessing/*.py
```

Nama argumen dan urutan eksekusi setiap runner harus mengikuti dokumentasi atau konfigurasi di direktori masing-masing. Repositori ini tidak menyertakan data input lengkap atau snapshot database siap pakai.

## Reproducibility dan keterlacakan

Setiap hasil formal idealnya disertai:

- konfigurasi sel (`c`, `k`, cakupan, DBMS);
- status *replay* dan target;
- ringkasan kueri berhasil/gagal;
- overlap;
- latensi;
- resource sebelum dan sesudah;
- status replika TiFlash untuk TiDB;
- checksum artefak;
- versi image dan konfigurasi DBMS.

Manifest dan SHA-256 memastikan file yang dipindahkan atau dicadangkan tidak berubah. SHA-256 tidak menggantikan validasi metodologis dan tidak membuktikan kausalitas.

## Lisensi dan sitasi

Kode dan artefak publik dalam repositori ini mengikuti ketentuan pada [`LICENSE`](LICENSE). Dataset FHVHV mengikuti ketentuan sumber resminya dan tidak didistribusikan ulang melalui repositori ini.

Jika menggunakan kode atau hasil penelitian ini, cantumkan sitasi artikel ilmiah setelah metadata publikasi final tersedia. Untuk sementara, rujuk repositori ini sebagai:

> Aryasatya Widyatna Akbar dan Meida Cahyo Untoro. *Evaluasi Kinerja dan Ketahanan TiDB versus PostgreSQL*. Repositori eksperimen artikel JAIC.

## Status repositori

Repositori ini disiapkan sebagai arsip kode dan hasil ringkas penelitian formal. Artefak yang tidak aman atau terlalu besar untuk GitHub disimpan terpisah sebagai backup penelitian dan tidak menjadi bagian dari distribusi publik.
