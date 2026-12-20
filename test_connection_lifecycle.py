from contextlib import redirect_stdout
import io
import sqlite3
import unittest
from unittest.mock import patch

import demo_recovery
import test_queue_core


class ConnectionLifecycle(unittest.TestCase):
    def test_formerly_leaking_paths_close_even_while_referenced(self):
        real_connect = sqlite3.connect
        connections = []

        def track(*args, **kw):
            conn = real_connect(*args, **kw)
            connections.append(conn)
            self.addCleanup(conn.close)
            return conn

        former_case = test_queue_core.TestQueue("test_pause_stop_and_pagination")
        with patch.object(sqlite3, "connect", side_effect=track), redirect_stdout(io.StringIO()):
            former_case.setUp()
            try:
                former_case.test_pause_stop_and_pagination()
                demo_recovery.main()
                self.assertTrue(connections)
                for conn in connections:
                    with self.assertRaises(sqlite3.ProgrammingError):
                        conn.execute("SELECT 1")
            finally:
                for conn in connections:
                    conn.close()
                former_case.doCleanups()
