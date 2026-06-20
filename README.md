# Simulasi & Pengujian Replikasi Database

Proyek kecil ini mensimulasikan konsep dari materi presentasi **"Database
Replication"** (Kelompok 5) — Master-Slave, Master-Master, serta mekanisme
Sinkron vs Asinkron — lalu menguji setiap konsep tersebut lewat unit test.

## Isi File

| File | Isi |
|---|---|
| `replication_simulation.py` | Implementasi simulasi (in-memory, tanpa server DB sungguhan): `DatabaseNode`, `MasterSlaveCluster`, `MasterMasterCluster`. |
| `test_replication.py` | 14 unit test yang membuktikan setiap klaim di slide benar-benar terjadi pada simulasi. |

## Cara Menjalankan

Cukup butuh Python 3, tidak perlu instal library tambahan:

```bash
python test_replication.py -v
```

Output `-v` (verbose) akan menampilkan nama tiap test beserta docstring-nya,
yang sengaja ditulis mengutip poin di slide — jadi hasil run langsung bisa
dipakai sebagai "bukti" saat presentasi.

## Pemetaan Test ke Slide

**Master-Slave (Slide 5 & 6)** — `TestMasterSlaveArsitektur`
- Slave menolak operasi `write()` (read-only)
- Master bisa `write()` & `read()`
- Data yang ditulis di Master terdistribusi ke seluruh Slave
- Simulasi failover: Slave dipromosikan jadi Master baru saat Master gagal
- Bottleneck: hanya Master yang berhak menulis

**Sinkron vs Asinkron (Slide 10, 11, 12)** — `TestReplikasiSinkronVsAsinkron`
- Sinkron: data langsung konsisten di slave tanpa perlu "menunggu"
- Sinkron: *zero data loss* walau Master gagal mendadak
- Asinkron: slave sempat memiliki data usang (*replication lag*) sebelum di-*flush*
- Asinkron: setelah di-*flush*, data akhirnya sampai ke slave
- Asinkron: risiko kehilangan data jika Master gagal **sebelum** sempat ter-*flush*

**Master-Master (Slide 7 & 8)** — `TestMasterMasterArsitektur`
- Kedua node bisa menerima `write()` (node tulis ganda)
- Semua node tetap identik (sinkronisasi universal)
- Konflik tercatat saat dua master menulis nilai berbeda untuk key yang sama
- Tidak ada *single point of failure* untuk operasi tulis

## Catatan

Ini adalah simulasi edukatif dengan struktur data Python biasa (`dict`) di
memori — bukan koneksi ke MySQL/PostgreSQL/dll. Tujuannya supaya konsep
arsitektur replikasi pada slide bisa "dipegang" dan diverifikasi lewat kode,
tanpa perlu menyiapkan server database sungguhan.
