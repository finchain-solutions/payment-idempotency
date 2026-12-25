import os
import tempfile
import threading
import unittest

from idempotency import IdempotencyStore, InProgressError, KeyReusedError, NotPendingError, SafeToRetry


class IdempotencyTests(unittest.TestCase):
    def setUp(self):
        self.now = 1_000_000.0
        self.store = IdempotencyStore(ttl_seconds=100, clock=lambda: self.now)
        self.calls = 0

    def charge(self):
        self.calls += 1
        return {"payment_id": self.calls, "status": "captured"}

    def test_repeat_returns_stored_response_and_charges_once(self):
        first = self.store.run("m1", "k1", {"amount": 100}, self.charge)
        second = self.store.run("m1", "k1", {"amount": 100}, self.charge)
        self.assertEqual(first, second)
        self.assertEqual(self.calls, 1)

    def test_key_order_in_body_does_not_matter(self):
        self.store.run("m1", "k1", {"a": 1, "b": 2}, self.charge)
        self.store.run("m1", "k1", {"b": 2, "a": 1}, self.charge)
        self.assertEqual(self.calls, 1)

    def test_same_key_with_other_body_is_rejected(self):
        self.store.run("m1", "k1", {"amount": 100}, self.charge)
        with self.assertRaises(KeyReusedError):
            self.store.run("m1", "k1", {"amount": 200}, self.charge)
        self.assertEqual(self.calls, 1)

    def test_scopes_are_independent(self):
        self.store.run("m1", "k1", {"amount": 100}, self.charge)
        self.store.run("m2", "k1", {"amount": 100}, self.charge)
        self.assertEqual(self.calls, 2)

    def test_unknown_outcome_keeps_key_locked(self):
        def timeout():
            raise TimeoutError("provider did not answer")

        with self.assertRaises(TimeoutError):
            self.store.run("m1", "k1", {"amount": 100}, timeout)
        with self.assertRaises(InProgressError):
            self.store.run("m1", "k1", {"amount": 100}, self.charge)
        self.assertEqual(self.calls, 0)

        self.store.resolve("m1", "k1", {"status": "captured"})
        self.assertEqual(self.store.run("m1", "k1", {"amount": 100}, self.charge), {"status": "captured"})
        self.assertEqual(self.calls, 0)

    def test_safe_failure_releases_key(self):
        def rejected():
            raise SafeToRetry("validation failed before sending")

        with self.assertRaises(SafeToRetry):
            self.store.run("m1", "k1", {"amount": 100}, rejected)
        self.store.run("m1", "k1", {"amount": 100}, self.charge)
        self.assertEqual(self.calls, 1)

    def test_expired_key_can_be_used_again(self):
        self.store.run("m1", "k1", {"amount": 100}, self.charge)
        self.now += 101
        self.store.run("m1", "k1", {"amount": 100}, self.charge)
        self.assertEqual(self.calls, 2)

    def test_purge_keeps_pending_keys(self):
        def boom():
            raise TimeoutError

        self.store.run("m1", "done", {}, self.charge)
        with self.assertRaises(TimeoutError):
            self.store.run("m1", "pending", {}, boom)
        self.now += 1000
        self.assertEqual(self.store.purge_expired(), 1)
        with self.assertRaises(InProgressError):
            self.store.run("m1", "pending", {}, self.charge)

    def test_concurrent_requests_run_the_operation_once(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "keys.db")
            IdempotencyStore(path).db.close()
            calls, results, release = [], [], threading.Event()

            def slow():
                calls.append(1)
                release.wait(2)
                return {"ok": True}

            def request():
                store = IdempotencyStore(path)
                try:
                    results.append(store.run("m1", "k1", {"amount": 1}, slow))
                except InProgressError:
                    results.append("in-progress")
                finally:
                    store.db.close()

            threads = [threading.Thread(target=request) for _ in range(5)]
            for t in threads:
                t.start()
            threading.Timer(0.5, release.set).start()
            for t in threads:
                t.join()
            self.assertEqual(len(calls), 1)
            self.assertEqual(len(results), 5)
            self.assertIn({"ok": True}, results)


    def test_threads_can_share_one_store(self):
        with tempfile.TemporaryDirectory() as d:
            store, errors = IdempotencyStore(os.path.join(d, "keys.db")), []

            def worker(n):
                for i in range(25):
                    try:
                        store.run("m1", f"{n}-{i}", {"amount": i}, lambda: {"ok": True})
                    except Exception as exc:  # collected and asserted below
                        errors.append(repr(exc))

            threads = [threading.Thread(target=worker, args=(n,)) for n in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            done = store.db.execute("SELECT COUNT(*) FROM idempotency WHERE state = 'done'").fetchone()[0]
            store.db.close()
            self.assertEqual((errors, done), ([], 100))

    def test_resolve_and_release_need_a_pending_key(self):
        first = self.store.run("m1", "k1", {"amount": 100}, self.charge)
        for call in (lambda: self.store.resolve("m1", "k1", {"status": "other"}), lambda: self.store.release("m1", "k1"),
                     lambda: self.store.resolve("m1", "typo", {}), lambda: self.store.release("m1", "typo")):
            with self.assertRaises(NotPendingError):
                call()
        self.assertEqual(self.store.run("m1", "k1", {"amount": 100}, self.charge), first)


if __name__ == "__main__":
    unittest.main()
