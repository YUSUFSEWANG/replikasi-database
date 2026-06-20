"""
Pengujian Sederhana - Simulasi Replikasi Database
====================================================
Materi : Master-Slave, Master-Master, Replikasi Sinkron vs Asinkron
Cara menjalankan:

    python test_replication.py -v

Setiap test case sengaja diberi nama & docstring yang merujuk ke poin
spesifik di slide presentasi, supaya mudah dijelaskan ulang saat
presentasi atau dimasukkan ke laporan.
"""

import unittest

from replication_simulation import (
    MasterSlaveCluster,
    MasterMasterCluster,
    ReplicationStrategy,
)


class TestMasterSlaveArsitektur(unittest.TestCase):
    """Slide 5 & 6: Arsitektur & Analisis Master-Slave."""

    def setUp(self):
        self.cluster = MasterSlaveCluster(strategy=ReplicationStrategy.SYNCHRONOUS)
        self.cluster.add_slave("Slave-1")
        self.cluster.add_slave("Slave-2")

    def test_slave_tidak_boleh_menerima_write(self):
        """Slide 5: Slave 'mendedikasikan dirinya hanya untuk melayani permintaan baca'."""
        slave = self.cluster.slaves[0]
        with self.assertRaises(PermissionError):
            slave.write("nama", "Budi")

    def test_master_bisa_write_dan_read(self):
        """Slide 5: Master 'melayani write dan juga dapat melayani read'."""
        self.cluster.write("nama", "Budi")
        self.assertEqual(self.cluster.master.read("nama"), "Budi")

    def test_data_terdistribusi_ke_semua_slave(self):
        """Slide 6 (Keuntungan): kueri baca bisa didistribusikan ke banyak slave."""
        self.cluster.write("saldo", 100000)
        for slave in self.cluster.slaves:
            self.assertEqual(slave.read("saldo"), 100000)

    def test_failover_slave_dipromosikan_jadi_master(self):
        """Slide 5: 'Mekanisme Failover' - slave naik jadi master baru."""
        self.cluster.write("status", "aktif")
        self.cluster.simulate_master_failure()
        new_master = self.cluster.promote_slave(0)
        self.assertEqual(new_master.role, "master")
        self.assertEqual(new_master.read("status"), "aktif")

    def test_write_hanya_bisa_lewat_satu_master_bottleneck(self):
        """Slide 6 (Kekurangan): 'Seluruh beban write bertumpu pada satu server'."""
        slave = self.cluster.slaves[0]
        with self.assertRaises(PermissionError):
            slave.write("produk", "Mouse")
        self.cluster.write("produk", "Mouse")  # hanya master yang berhak
        self.assertEqual(self.cluster.master.read("produk"), "Mouse")


class TestReplikasiSinkronVsAsinkron(unittest.TestCase):
    """Slide 10, 11 & 12: Perbandingan Replikasi Sinkron vs Asinkron."""

    def test_sinkron_data_langsung_konsisten_tanpa_flush(self):
        """Slide 10: 'Konsistensi Absolut - identik di semua node'."""
        cluster = MasterSlaveCluster(strategy=ReplicationStrategy.SYNCHRONOUS)
        cluster.add_slave("Slave-1")
        cluster.write("harga", 50000)
        self.assertEqual(cluster.slaves[0].read("harga"), 50000)

    def test_sinkron_zero_data_loss_saat_failover(self):
        """Slide 10: 'Zero Data Loss' - aman walau master tiba-tiba gagal."""
        cluster = MasterSlaveCluster(strategy=ReplicationStrategy.SYNCHRONOUS)
        cluster.add_slave("Slave-1")
        cluster.write("harga", 50000)
        cluster.simulate_master_failure()
        new_master = cluster.promote_slave(0)
        self.assertEqual(new_master.read("harga"), 50000)

    def test_asinkron_slave_sempat_stale_sebelum_flush(self):
        """Slide 11: 'Replication Lag - replika mungkin memiliki data sesaat usang (stale)'."""
        cluster = MasterSlaveCluster(strategy=ReplicationStrategy.ASYNCHRONOUS)
        cluster.add_slave("Slave-1")
        cluster.write("harga", 50000)
        self.assertIsNone(cluster.slaves[0].read("harga"))  # belum sampai ke slave

    def test_asinkron_slave_terupdate_setelah_flush(self):
        """Setelah replikasi tuntas (disimulasikan via flush_replication), data sampai."""
        cluster = MasterSlaveCluster(strategy=ReplicationStrategy.ASYNCHRONOUS)
        cluster.add_slave("Slave-1")
        cluster.write("harga", 50000)
        cluster.flush_replication()
        self.assertEqual(cluster.slaves[0].read("harga"), 50000)

    def test_asinkron_risiko_kehilangan_data_saat_failover_mendadak(self):
        """Slide 11: 'Risiko Durabilitas - rentan kehilangan data jika Master mati
        sebelum data sempat ditransmisikan ke replika'."""
        cluster = MasterSlaveCluster(strategy=ReplicationStrategy.ASYNCHRONOUS)
        cluster.add_slave("Slave-1")
        cluster.write("harga", 50000)         # baru masuk antrian, BELUM di-flush
        cluster.simulate_master_failure()      # master mati mendadak
        new_master = cluster.promote_slave(0)  # slave lama naik tanpa data terbaru
        self.assertIsNone(new_master.read("harga"))  # data 50000 HILANG


class TestMasterMasterArsitektur(unittest.TestCase):
    """Slide 7 & 8: Arsitektur & Analisis Master-Master."""

    def setUp(self):
        self.cluster = MasterMasterCluster()
        self.cluster.add_master("Master-A")
        self.cluster.add_master("Master-B")

    def test_kedua_node_boleh_menerima_write(self):
        """Slide 7: 'Node Tulis Ganda - semuanya dapat menerima operasi tulis'."""
        self.cluster.write(0, "stok", 50)
        self.cluster.write(1, "harga", 25000)
        self.assertEqual(self.cluster.masters[0].read("harga"), 25000)
        self.assertEqual(self.cluster.masters[1].read("stok"), 50)

    def test_sinkronisasi_universal_seluruh_node_identik(self):
        """Slide 7: 'Sinkronisasi Universal - disinkronkan melintasi semua node'."""
        self.cluster.write(0, "kota", "Makassar")
        self.cluster.write(1, "provinsi", "Sulawesi Selatan")
        self.assertTrue(self.cluster.is_consistent())

    def test_konflik_tercatat_saat_dua_master_tulis_nilai_berbeda(self):
        """Slide 8: 'Resolusi konflik menjadi masalah serius saat data dimodifikasi
        serentak di node berbeda'."""
        self.cluster.write(0, "harga", 10000)
        self.cluster.write(1, "harga", 15000)  # key sama, nilai beda -> konflik
        self.assertEqual(len(self.cluster.conflict_log), 1)
        self.assertEqual(self.cluster.conflict_log[0]["nilai_baru"], 15000)

    def test_tidak_ada_single_point_of_failure_untuk_write(self):
        """Slide 7: 'Ketahanan Optimal - tidak ada SPOF untuk operasi penulisan'."""
        self.cluster.masters[0].is_alive = False  # Master-A down
        result = self.cluster.write(1, "status", "tetap_online")  # Master-B tetap jalan
        self.assertIn("OK", result)


if __name__ == "__main__":
    unittest.main(verbosity=2)
