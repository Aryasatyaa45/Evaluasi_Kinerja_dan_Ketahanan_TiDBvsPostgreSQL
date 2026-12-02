# Audit kesetaraan hasil akhir — seri mingguan 1–7 Januari 2025

**Hasil: 9/9 pasangan sel cocok** untuk `c={650,1300,1950} × k={1,4,8}`. Setiap target TiDB dan PostgreSQL menghasilkan **42.242 baris** agregasi zona-jam, `SUM(trip_count)=4.235.197`, dan SHA-256 hasil kanonis yang sama: `ed285711c86ecc2d51ee7c24545d1a6654d5554d1f9712b245de39466f40b448`.

## Metode dan bukti

- Sumber: snapshot fisik hasil mingguan yang sudah dicadangkan di `../TiDB_Mingguan/` dan `../PostgreSQL_Mingguan/`; SHA-256 kedua arsip diverifikasi ulang di VM sebelum salinannya dipulihkan ke folder audit terisolasi. Tabel dan identitas sel berasal dari `validation-summary.json` kesembilan run per DBMS.
- Kueri akhir per target: `pickup_zone_id`, bucket `event_datetime` per jam, `COUNT(*)`, `MIN(request_datetime)`; urut `pickup_zone_id, jam`. Output kedua klien dinormalisasi ke pemisah tab dan baris LF sebelum SHA-256 dihitung secara streaming. Setiap sel diuji dengan jumlah baris dan total perjalanan, bukan hash saja.
- TiDB v8.5.2 dibaca melalui **TiKV row-store** dengan session isolation `tikv` karena metadata replika TiFlash target sudah dinonaktifkan setelah validasi run aslinya; PostgreSQL 16.15 dibaca dari snapshot fisiknya. Kedua DBMS dijalankan **bergantian** di project Compose audit `weeklyaudit`. Tidak ada replay/benchmark ulang, perubahan target asli, atau penghapusan snapshot sumber.
- `weekly-manifest.json`: pemetaan sembilan pasangan; `weekly-tidb.json`, `weekly-postgres.json`: hash/jumlah per target; `weekly-comparison.json`: kesembilan hasil pembandingan. `audit_weekly_results.py`, `run_weekly_audit.py`, `compose.yaml`: kode dan konfigurasi audit. SHA-256 `weekly-comparison.json` VM/lokal identik `b4dfb00633421de31cb57155a43796a5a13cc679b3ba354e2fe4ae3512dceb34`.

## Batas kesimpulan

Audit ini membuktikan **kesetaraan result set agregat pada kondisi akhir**. Ini **tidak** membuktikan bahwa respons kueri pada setiap saat selama replay setara, bahwa jalur TiFlash menghasilkan respons identik saat kontensi, ataupun bahwa perbedaan latensi disebabkan arsitektur saja. Data mentah `trip_id` satu per satu tidak dibandingkan langsung; yang dibandingkan adalah seluruh baris hasil kueri zona-jam representatif.

Container audit telah dihentikan; salinan snapshot dan arsip input audit masih berada di VM pada `artifacts/audits/weekly-result-equivalence-20261114/`. Snapshot PostgreSQL asli dan backup lokal `Q:` tidak disentuh. **Belum ada cleanup audit maupun deallocation VM** tanpa keputusan Mak.
