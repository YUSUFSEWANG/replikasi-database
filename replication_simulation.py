"""
Simulasi Replikasi Database
============================
Materi   : Database Replication - Master-Slave, Master-Master, Sinkron vs Asinkron
Kelompok : 5 (RPLA)

Modul ini berisi implementasi SEDERHANA (in-memory, tanpa server database
sungguhan) untuk mensimulasikan konsep-konsep yang dibahas di slide presentasi,
supaya mekanismenya bisa dipahami sekaligus DIUJI lewat unit test
(lihat test_replication.py).
"""

from enum import Enum


class ReplicationStrategy(Enum):
    SYNCHRONOUS = "Sinkron"
    ASYNCHRONOUS = "Asinkron"


class DatabaseNode:
    """Satu node database. Bisa berperan sebagai 'master' atau 'slave'."""

    def __init__(self, name: str, role: str = "master"):
        self.name = name
        self.role = role          # "master" -> boleh WRITE & READ, "slave" -> READ saja
        self.data = {}
        self.is_alive = True

    def write(self, key, value):
        """WRITE hanya boleh dilakukan node berperan 'master' (Slide 5)."""
        if self.role == "slave":
            raise PermissionError(
                f"'{self.name}' berperan sebagai SLAVE (read-only), "
                "tidak bisa menerima operasi WRITE."
            )
        if not self.is_alive:
            raise ConnectionError(f"'{self.name}' sedang down, tidak bisa menerima WRITE.")
        self.data[key] = value

    def read(self, key):
        if not self.is_alive:
            raise ConnectionError(f"'{self.name}' sedang down, tidak bisa menerima READ.")
        return self.data.get(key)

    def _receive_replication(self, key, value):
        """Dipanggil oleh cluster untuk menyalin data masuk. Bukan untuk dipanggil langsung."""
        self.data[key] = value

    def __repr__(self):
        return f"<DatabaseNode {self.name} role={self.role} alive={self.is_alive}>"


class MasterSlaveCluster:
    """
    Simulasi arsitektur MASTER-SLAVE (Slide 5 & 6).

    - Semua WRITE wajib lewat Master.
    - Slave hanya melayani READ, datanya berasal dari replikasi Master.
    - Mendukung dua strategi replikasi (Slide 10 & 11):
        * SYNCHRONOUS  -> data langsung tersalin ke semua slave saat write() dipanggil.
        * ASYNCHRONOUS -> write() langsung 'commit' di master, data ditampung di
                           pending_queue dan baru sampai ke slave saat flush_replication()
                           dipanggil (mensimulasikan replication lag).
    """

    def __init__(self, strategy: ReplicationStrategy = ReplicationStrategy.ASYNCHRONOUS):
        self.master = DatabaseNode("Master", role="master")
        self.slaves = []
        self.strategy = strategy
        self.pending_queue = []  # antrian data yang "sedang dikirim" ke slave (mode asinkron)

    def add_slave(self, name: str) -> DatabaseNode:
        slave = DatabaseNode(name, role="slave")
        self.slaves.append(slave)
        return slave

    def write(self, key, value) -> str:
        self.master.write(key, value)

        if self.strategy == ReplicationStrategy.SYNCHRONOUS:
            # Master "menunggu" ack: data langsung disalin ke seluruh slave yang hidup.
            for slave in self.slaves:
                if slave.is_alive:
                    slave._receive_replication(key, value)
            return "OK - commit synchronous (semua slave aktif sudah konsisten)"

        # Mode ASYNCHRONOUS: client langsung dikonfirmasi, replikasi menyusul.
        self.pending_queue.append((key, value))
        return "OK - commit asynchronous (replikasi berjalan menyusul)"

    def flush_replication(self):
        """Mensimulasikan 'waktu berjalan' sampai antrian replikasi asinkron tuntas terkirim."""
        for key, value in self.pending_queue:
            for slave in self.slaves:
                if slave.is_alive:
                    slave._receive_replication(key, value)
        self.pending_queue.clear()

    def simulate_master_failure(self):
        """Slide 5: simulasi Master mengalami kegagalan mendadak."""
        self.master.is_alive = False

    def promote_slave(self, index: int) -> DatabaseNode:
        """Slide 5: Mekanisme Failover -> slave dipromosikan jadi Master baru."""
        new_master = self.slaves.pop(index)
        new_master.role = "master"
        new_master.is_alive = True
        self.master = new_master
        return new_master


class MasterMasterCluster:
    """
    Simulasi arsitektur MASTER-MASTER (Slide 7 & 8).

    - Semua node berperan sebagai master & boleh menerima WRITE.
    - Setiap WRITE di satu node otomatis direplikasi ke node master lainnya.
    - conflict_log mencatat saat dua master menulis nilai BERBEDA untuk key yang
      sama (Slide 8: 'Resolusi konflik menjadi masalah serius').
    """

    def __init__(self):
        self.masters = []
        self.conflict_log = []

    def add_master(self, name: str) -> DatabaseNode:
        node = DatabaseNode(name, role="master")
        self.masters.append(node)
        return node

    def write(self, node_index: int, key, value) -> str:
        source = self.masters[node_index]
        source.write(key, value)

        for i, node in enumerate(self.masters):
            if i == node_index:
                continue
            existing = node.data.get(key)
            if existing is not None and existing != value:
                self.conflict_log.append({
                    "key": key,
                    "node_konflik": node.name,
                    "nilai_sebelumnya": existing,
                    "node_sumber": source.name,
                    "nilai_baru": value,
                })
            node._receive_replication(key, value)

        return f"OK - ditulis di '{source.name}', direplikasi ke {len(self.masters) - 1} node lain"

    def is_consistent(self) -> bool:
        """Slide 7: 'Sinkronisasi Universal' -> semua node seharusnya identik."""
        if not self.masters:
            return True
        reference = self.masters[0].data
        return all(node.data == reference for node in self.masters[1:])
