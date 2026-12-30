"""Exercise the worker benchmark's Linux memory sampler using a private procfs tree."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import run


class ProcessTreePssTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.proc = Path(tmp.name)
        root = patch.object(run, "PROC_ROOT", self.proc)
        root.start()
        self.addCleanup(root.stop)

    def process(self, pid, ppid, pss, name="worker", state="S"):
        path = self.proc / str(pid)
        (path / "task" / str(pid)).mkdir(parents=True)
        (path / "stat").write_text(f"{pid} ({name}) {state} {ppid} 1 1 0\n")
        (path / "smaps_rollup").write_text(
            f"Rss:  999 kB\nPss:  {pss} kB\nPss_Anon:  1 kB\nSwapPss:  7 kB\n"
        )
        return path

    def test_children_of_secondary_threads_count_once(self):
        root = self.process(10, 1, 100)
        child = self.process(20, 10, 30)
        grandchild = self.process(30, 20, 7)
        (root / "task/10/children").write_text("")
        (root / "task/11").mkdir()
        (root / "task/11/children").write_text("20 20 ")
        (child / "task/20/children").write_text("30 ")
        (grandchild / "task/30/children").write_text("")
        with patch.object(run, "_children_by_parent", side_effect=AssertionError("unexpected fallback")):
            self.assertEqual(run.process_tree_pss_kib(10), 137)

    def test_missing_children_files_use_stat_parent_and_all_descendants(self):
        self.process(10, 1, 100)
        # Field 2 can contain spaces, closing parentheses and a false PPID.
        self.process(20, 10, 30, name="cc ) S 1 (job)")
        self.process(30, 20, 7)
        self.process(40, 10, 5)
        self.process(50, 1, 400, name="other ) S 10")
        self.assertEqual(run.process_tree_pss_kib(10), 142)

    def test_exiting_child_redistributes_shared_pages_to_parent(self):
        root = self.process(10, 1, 100)
        (self.process(20, 10, 30) / "stat").unlink()
        child = self.process(30, 10, 7)
        self.process(40, 10, 5)
        read = Path.read_text

        def exit_after_parent_read(path, *args, **kwargs):
            data = read(path, *args, **kwargs)
            if path == root / "smaps_rollup" and (child / "stat").exists():
                (child / "stat").unlink()
                (child / "smaps_rollup").unlink()
                path.write_text("Pss: 104 kB\n")
            return data

        with patch.object(Path, "read_text", exit_after_parent_read):
            # Only a fresh parent reading and the live sibling may contribute.
            self.assertEqual(run.process_tree_pss_kib(10), 109)

    def test_continuous_churn_rejects_the_sample(self):
        self.process(10, 1, 100)
        self.process(20, 10, 30)
        snapshots = [{10}, {10, 20}, {10}, {10, 20}]
        with patch.object(run, "_process_tree", side_effect=snapshots):
            with self.assertRaisesRegex(RuntimeError, "Unstable process tree"):
                run.process_tree_pss_kib(10)

    def test_child_becomes_a_zombie_but_stays_in_the_kernel_child_list(self):
        root = self.process(10, 1, 100)
        child = self.process(20, 10, 20)
        (root / "task/10/children").write_text("20 ")
        (child / "task/20/children").write_text("")
        read = Path.read_text

        def exit_after_parent_read(path, *args, **kwargs):
            if path == child / "smaps_rollup" and b") Z " in (child / "stat").read_bytes():
                raise ProcessLookupError
            data = read(path, *args, **kwargs)
            if path == root / "smaps_rollup":
                # Until waitpid, the PID remains listed after releasing its pages.
                (child / "stat").write_text("20 (worker) Z 10 1 1 0\n")
                path.write_text("Pss: 115 kB\n")
            return data

        with patch.object(Path, "read_text", exit_after_parent_read):
            self.assertEqual(run.process_tree_pss_kib(10), 115)

    def test_zombie_can_lose_its_memory_map(self):
        root = self.process(10, 1, 100)
        zombie = self.process(20, 10, 30, state="Z")
        self.process(30, 10, 7)
        (root / "task/10/children").write_text("20 30 ")
        original_open = Path.open

        def open_map(path, *args, **kwargs):
            if path == zombie / "smaps_rollup":
                raise ProcessLookupError
            return original_open(path, *args, **kwargs)

        with patch.object(Path, "open", open_map):
            self.assertEqual(run.process_tree_pss_kib(10), 107)

    def test_missing_server_is_an_error(self):
        self.process(20, 10, 30)
        with self.assertRaises(FileNotFoundError):
            run.process_tree_pss_kib(10)

    def test_server_exits_after_its_memory_is_read(self):
        root = self.process(10, 1, 100)
        read = run._pss_kib

        def exit_after_read(pid):
            value = read(pid)
            (root / "stat").unlink()
            return value

        with patch.object(run, "_pss_kib", exit_after_read):
            with self.assertRaises(ProcessLookupError):
                run.process_tree_pss_kib(10)

    def test_missing_pss_is_not_a_zero_measurement(self):
        root = self.process(10, 1, 100)
        (root / "smaps_rollup").write_text("Rss: 999 kB\n")
        with self.assertRaisesRegex(RuntimeError, "No Pss"):
            run.process_tree_pss_kib(10)


if __name__ == "__main__":
    unittest.main()
