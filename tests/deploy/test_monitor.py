"""The /proc parsers of deploy.monitor, on text in the kernel's formats (the monitor itself runs only on Linux)."""
from deploy.monitor import cpu_fields, disk_bytes, meminfo, net_bytes, proc_cpu_ticks


def test_cpu_fields_first_line_only() -> None:
    stat = "cpu  100 2 30 800 5 1 2 7 0 0\ncpu0 50 1 15 400 2 0 1 3 0 0\n"
    assert cpu_fields(stat) == {"user": 100, "nice": 2, "system": 30, "idle": 800, "iowait": 5, "irq": 1,
                                "softirq": 2, "steal": 7}


def test_meminfo_in_kb() -> None:
    m = meminfo("MemTotal:        2014288 kB\nMemAvailable:    1500000 kB\nHugePages_Total:       0\n")
    assert m == {"MemTotal": 2014288, "MemAvailable": 1500000, "HugePages_Total": 0}


def test_disk_bytes_whole_disks_only() -> None:
    text = ("   8       0 vda 100 0 2000 0 50 0 4000 0 0 0 0\n"
            "   8       1 vda1 90 0 1800 0 45 0 3600 0 0 0 0\n"           # a partition of vda: not counted again
            " 259       0 nvme0n1 1 0 10 0 1 0 20 0 0 0 0\n"
            "   7       0 loop0 5 0 50 0 0 0 0 0 0 0 0\n")
    assert disk_bytes(text) == ((2000 + 10) * 512, (4000 + 20) * 512)


def test_net_bytes_without_loopback() -> None:
    text = ("Inter-|   Receive                                                |  Transmit\n"
            " face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n"
            "    lo: 999 9 0 0 0 0 0 0 999 9 0 0 0 0 0 0\n"
            "  eth0: 1000 10 0 0 0 0 0 0 500 5 0 0 0 0 0 0\n")
    assert net_bytes(text) == (1000, 500)


def test_proc_cpu_ticks_with_spaces_in_the_name() -> None:
    stat = "1234 (python -m x) S 1 1234 1234 0 -1 4194560 100 0 0 0 250 50 0 0 20 0 3 0 100 0 0"
    assert proc_cpu_ticks(stat) == 300
