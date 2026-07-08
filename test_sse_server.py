import json
import queue
import unittest

import sse_server


class RecordingLock:
    def __init__(self):
        self.depth = 0
        self.enters = 0

    def __enter__(self):
        self.enters += 1
        self.depth += 1
        return self

    def __exit__(self, exc_type, exc, tb):
        self.depth -= 1


class RecordingClients:
    def __init__(self, lock):
        self.lock = lock
        self.items = []
        self.add_depths = []

    def add(self, item):
        self.add_depths.append(self.lock.depth)
        self.items.append(item)

    def discard(self, item):
        if item in self.items:
            self.items.remove(item)

    def __iter__(self):
        return iter(list(self.items))


class RecordingQueue:
    def __init__(self, lock):
        self.lock = lock
        self.items = []
        self.put_depths = []

    def put_nowait(self, item):
        self.put_depths.append(self.lock.depth)
        self.items.append(item)


class HelloSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.orig_clients = sse_server._clients
        self.orig_lock = sse_server._clients_lock
        self.orig_snapshot = sse_server._hello_snapshot
        sse_server._clients = set()
        sse_server._clients_lock = self.orig_lock
        sse_server._hello_snapshot = None

    def tearDown(self):
        sse_server._clients = self.orig_clients
        sse_server._clients_lock = self.orig_lock
        sse_server._hello_snapshot = self.orig_snapshot

    def test_hello_line_is_cached_as_unsequenced_snapshot(self):
        line = '{"type":"hello","seq":7,"schema":"matrix-pulse-1","parserVersion":"pv","windowMs":250,"source":"journalctl"}'

        sse_server.broadcast(line)

        snapshot = json.loads(sse_server._hello_snapshot)
        self.assertEqual(snapshot["type"], "hello")
        self.assertTrue(snapshot["snapshot"])
        self.assertNotIn("seq", snapshot)
        self.assertEqual(snapshot["parserVersion"], "pv")
        self.assertEqual(snapshot["windowMs"], 250)

    def test_live_hello_is_delivered_unchanged_to_connected_clients(self):
        q = queue.Queue()
        sse_server._clients.add(q)
        line = '{"type":"hello","seq":3,"schema":"matrix-pulse-1","parserVersion":"pv","windowMs":100}'

        sse_server.broadcast(line)

        self.assertEqual(q.get_nowait(), line)

    def test_new_client_receives_cached_snapshot(self):
        line = '{"type":"hello","seq":3,"schema":"matrix-pulse-1","parserVersion":"pv","windowMs":100}'
        sse_server.broadcast(line)
        q = queue.Queue()

        sse_server.register_client(q)

        replay = json.loads(q.get_nowait())
        self.assertTrue(replay["snapshot"])
        self.assertNotIn("seq", replay)

    def test_malformed_line_does_not_break_broadcast(self):
        q = queue.Queue()
        sse_server._clients.add(q)

        sse_server.broadcast('{not json')

        self.assertEqual(q.get_nowait(), '{not json')
        self.assertIsNone(sse_server._hello_snapshot)

    def test_non_hello_does_not_replace_cached_hello(self):
        hello = '{"type":"hello","seq":1,"schema":"matrix-pulse-1","parserVersion":"pv","windowMs":100}'
        sse_server.broadcast(hello)
        cached = sse_server._hello_snapshot

        sse_server.broadcast('{"type":"frame","seq":2,"arrivals":0,"applies":0,"disconnected":0}')

        self.assertEqual(sse_server._hello_snapshot, cached)

    def test_registration_replay_happens_under_one_lock(self):
        lock = RecordingLock()
        clients = RecordingClients(lock)
        q = RecordingQueue(lock)
        sse_server._clients_lock = lock
        sse_server._clients = clients
        sse_server._hello_snapshot = '{"type":"hello","snapshot":true,"schema":"matrix-pulse-1"}'

        sse_server.register_client(q)

        self.assertEqual(lock.enters, 1)
        self.assertEqual(clients.add_depths, [1])
        self.assertEqual(q.put_depths, [1])
        self.assertEqual(q.items, [sse_server._hello_snapshot])


if __name__ == "__main__":
    unittest.main()
