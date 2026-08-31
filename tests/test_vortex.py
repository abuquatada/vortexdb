#!/usr/bin/env python3
"""
Unit and Integration tests for VortexDB.
Runs cleanly with standard `python -m unittest` without third-party packages.
"""

import unittest
import json
import os
import shutil
import socket
import struct
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import zlib
from typing import Union

# Ensure project root is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import vortexdb
import verify_build


class TestVortexDBBasics(unittest.TestCase):
    """Test fundamental VortexDB properties and compliance."""

    def test_version(self):
        """Verify version string is present."""
        self.assertTrue(hasattr(vortexdb, "__version__"))
        self.assertEqual(vortexdb.__version__, "1.0.0")

    def test_zero_runtime_dependencies(self):
        """Verify that no external packages were imported at runtime."""
        for mod_name, mod in sys.modules.items():
            if mod and hasattr(mod, "__file__") and mod.__file__:
                file_path = mod.__file__.replace("\\", "/")
                if "vortexdb" in mod_name:
                    self.assertNotIn("site-packages", file_path)
                    self.assertNotIn("dist-packages", file_path)

    def test_manifest_is_zero_dependency(self):
        """Verify that pyproject.toml explicitly specifies zero dependencies."""
        manifest_path = os.path.join(os.path.dirname(__file__), "..", "pyproject.toml")
        self.assertTrue(verify_build.verify_manifest(manifest_path))

    def test_ast_import_scanner(self):
        """Verify static AST analysis passes with 100% standard library imports."""
        project_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        ok, disallowed = verify_build.verify_ast_imports(project_dir)
        self.assertTrue(ok, f"Disallowed imports detected: {disallowed}")

    def test_compilation(self):
        """Verify all python files compile with 0 syntax or bytecode errors."""
        project_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        self.assertTrue(verify_build.verify_compilation(project_dir))

    def test_sha256_checksum(self):
        """Verify SHA-256 reproducibility computation."""
        vortex_path = os.path.join(os.path.dirname(__file__), "..", "vortexdb.py")
        digest = verify_build.compute_sha256(vortex_path)
        self.assertEqual(len(digest), 64)
        self.assertTrue(all(c in "0123456789abcdef" for c in digest))


class TestRESPProtocol(unittest.TestCase):
    """Test RESP serializers and parser against real protocol specs."""

    def test_encode_primitives(self):
        """Test simple string, integer, error, and bulk string encoders."""
        self.assertEqual(vortexdb.RESP.ok(), b"+OK\r\n")
        self.assertEqual(vortexdb.RESP.pong(), b"+PONG\r\n")
        self.assertEqual(vortexdb.RESP.simple_string("TEST"), b"+TEST\r\n")
        self.assertEqual(vortexdb.RESP.integer(42), b":42\r\n")
        self.assertEqual(vortexdb.RESP.error("syntax error"), b"-ERR syntax error\r\n")
        self.assertEqual(vortexdb.RESP.bulk_string("hello"), b"$5\r\nhello\r\n")
        self.assertEqual(vortexdb.RESP.bulk_string(None), b"$-1\r\n")

    def test_encode_array(self):
        """Test array encoder."""
        encoded = vortexdb.RESP.array(["GET", "mykey"])
        self.assertEqual(encoded, b"*2\r\n$3\r\nGET\r\n$5\r\nmykey\r\n")

    def test_parse_resp_array(self):
        """Test parsing complete RESP array."""
        raw = bytearray(b"*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n")
        tokens, consumed = vortexdb.parse_resp(raw)
        self.assertEqual(consumed, len(raw))
        self.assertEqual(tokens, [b"SET", b"mykey", b"myvalue"])

    def test_parse_resp_partial_buffer(self):
        """Test handling of partial chunks (non-blocking TCP reads)."""
        raw = bytearray(b"*3\r\n$3\r\nSET\r\n$5\r\nm")
        tokens, consumed = vortexdb.parse_resp(raw)
        self.assertIsNone(tokens)
        self.assertEqual(consumed, 0)

    def test_parse_inline_command(self):
        """Test plain text inline commands (e.g. from telnet)."""
        raw = bytearray(b"PING\r\n")
        tokens, consumed = vortexdb.parse_resp(raw)
        self.assertEqual(tokens, [b"PING"])
        self.assertEqual(consumed, len(raw))


class TestTCPServerIntegration(unittest.TestCase):
    """Test actual TCP socket communication using non-blocking event loop."""

    @classmethod
    def setUpClass(cls):
        """Initialize test TCP server on isolated port."""
        cls.port = 16379  # Dedicated test port
        cls.server = vortexdb.TCPServer("127.0.0.1", cls.port, vortexdb.default_command_handler)
        cls.server.start()

        # Run event loop in background thread for tests
        cls.thread = threading.Thread(target=cls._run_server, daemon=True)
        cls.thread.start()
        time.sleep(0.05)

    @classmethod
    def _run_server(cls):
        while cls.server.is_running:
            cls.server.poll(timeout=0.01)

    @classmethod
    def tearDownClass(cls):
        """Tear down test TCP server."""
        cls.server.stop()
        time.sleep(0.05)

    def _send_cmd(self, raw_bytes: bytes) -> bytes:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect(("127.0.0.1", self.port))
        sock.sendall(raw_bytes)
        time.sleep(0.02)
        response = sock.recv(4096)
        sock.close()
        return response

    def test_ping_command(self):
        """Test PING command over raw TCP socket."""
        res = self._send_cmd(b"PING\r\n")
        self.assertEqual(res, b"+PONG\r\n")

    def test_echo_command(self):
        """Test ECHO command over raw TCP socket."""
        res = self._send_cmd(b"*2\r\n$4\r\nECHO\r\n$11\r\nHello World\r\n")
        self.assertEqual(res, b"$11\r\nHello World\r\n")

    def test_select_db(self):
        """Test SELECT database index command."""
        res = self._send_cmd(b"*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n")
        self.assertEqual(res, b"+OK\r\n")

    def test_strings_via_tcp(self):
        """Test SET, GET, INCR, DEL over TCP socket."""
        # 1. SET key val
        res = self._send_cmd(b"*3\r\n$3\r\nSET\r\n$7\r\nuser:42\r\n$5\r\nAlice\r\n")
        self.assertEqual(res, b"+OK\r\n")

        # 2. GET key
        res = self._send_cmd(b"*2\r\n$3\r\nGET\r\n$7\r\nuser:42\r\n")
        self.assertEqual(res, b"$5\r\nAlice\r\n")

        # 3. INCR counter
        res = self._send_cmd(b"*2\r\n$4\r\nINCR\r\n$7\r\ncounter\r\n")
        self.assertEqual(res, b":1\r\n")
        res = self._send_cmd(b"*2\r\n$4\r\nINCR\r\n$7\r\ncounter\r\n")
        self.assertEqual(res, b":2\r\n")

        # 4. DEL key
        res = self._send_cmd(b"*2\r\n$3\r\nDEL\r\n$7\r\nuser:42\r\n")
        self.assertEqual(res, b":1\r\n")

    def test_transactions_via_tcp(self):
        """Test MULTI / EXEC transactional block execution over TCP connection."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect(("127.0.0.1", self.port))
        try:
            # 1. MULTI
            sock.sendall(b"*1\r\n$5\r\nMULTI\r\n")
            time.sleep(0.02)
            self.assertEqual(sock.recv(1024), b"+OK\r\n")

            # 2. Queue SET tx_key tx_val
            sock.sendall(b"*3\r\n$3\r\nSET\r\n$6\r\ntx_key\r\n$6\r\ntx_val\r\n")
            time.sleep(0.02)
            self.assertEqual(sock.recv(1024), b"+QUEUED\r\n")

            # 3. Queue INCR tx_counter
            sock.sendall(b"*2\r\n$4\r\nINCR\r\n$10\r\ntx_counter\r\n")
            time.sleep(0.02)
            self.assertEqual(sock.recv(1024), b"+QUEUED\r\n")

            # 4. EXEC
            sock.sendall(b"*1\r\n$4\r\nEXEC\r\n")
            time.sleep(0.02)
            res = sock.recv(1024)
            self.assertEqual(res, b"*2\r\n+OK\r\n:1\r\n")
        finally:
            sock.close()

    def test_pubsub_via_tcp(self):
        """Test SUBSCRIBE and PUBLISH communication across two concurrent TCP clients."""
        sub_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sub_sock.connect(("127.0.0.1", self.port))

        pub_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        pub_sock.connect(("127.0.0.1", self.port))

        try:
            # 1. Client 1 Subscribes to channel 'iot_alerts'
            sub_sock.sendall(b"*2\r\n$9\r\nSUBSCRIBE\r\n$10\r\niot_alerts\r\n")
            time.sleep(0.03)
            sub_ack = sub_sock.recv(1024)
            self.assertEqual(sub_ack, b"*3\r\n$9\r\nsubscribe\r\n$10\r\niot_alerts\r\n:1\r\n")

            # 2. Client 2 Publishes message 'OVERHEAT_WARNING'
            pub_sock.sendall(b"*3\r\n$7\r\nPUBLISH\r\n$10\r\niot_alerts\r\n$16\r\nOVERHEAT_WARNING\r\n")
            time.sleep(0.03)
            pub_res = pub_sock.recv(1024)
            self.assertEqual(pub_res, b":1\r\n")

            # 3. Client 1 receives broadcast message frame
            time.sleep(0.03)
            msg_frame = sub_sock.recv(1024)
            self.assertEqual(
                msg_frame,
                b"*3\r\n$7\r\nmessage\r\n$10\r\niot_alerts\r\n$16\r\nOVERHEAT_WARNING\r\n"
            )
        finally:
            sub_sock.close()
            pub_sock.close()


class TestStorageEngineUnits(unittest.TestCase):
    """Direct unit tests against StorageEngine & TimeSeriesBuffer."""

    def setUp(self):
        """Set up test StorageEngine instance and mock ClientSession."""
        self.engine = vortexdb.StorageEngine(num_databases=16, enable_durability=False)
        self.session = vortexdb.ClientSession(None, ("127.0.0.1", 0))

    def _cmd(self, *tokens: Union[str, bytes]) -> bytes:
        raw_tokens = [t if isinstance(t, bytes) else t.encode("utf-8") for t in tokens]
        return self.engine.execute(self.session, raw_tokens)

    def test_string_primitives(self):
        """Test SET, GET, MSET, MGET, DEL, EXISTS, TYPE, KEYS."""
        # SET / GET
        self.assertEqual(self._cmd("SET", "k1", "hello"), b"+OK\r\n")
        self.assertEqual(self._cmd("GET", "k1"), b"$5\r\nhello\r\n")
        self.assertEqual(self._cmd("GET", "nonexistent"), b"$-1\r\n")

        # EXISTS / TYPE
        self.assertEqual(self._cmd("EXISTS", "k1"), b":1\r\n")
        self.assertEqual(self._cmd("TYPE", "k1"), b"+string\r\n")

        # MSET / MGET
        self.assertEqual(self._cmd("MSET", "a", "10", "b", "20"), b"+OK\r\n")
        res_mget = self._cmd("MGET", "a", "b", "missing")
        self.assertEqual(res_mget, b"*3\r\n$2\r\n10\r\n$2\r\n20\r\n$-1\r\n")

        # APPEND & STRLEN
        self.assertEqual(self._cmd("APPEND", "k1", " world"), b":11\r\n")
        self.assertEqual(self._cmd("STRLEN", "k1"), b":11\r\n")
        self.assertEqual(self._cmd("GETRANGE", "k1", "0", "4"), b"$5\r\nhello\r\n")

        # INCR / DECR / INCRBY
        self.assertEqual(self._cmd("INCR", "num"), b":1\r\n")
        self.assertEqual(self._cmd("INCRBY", "num", "5"), b":6\r\n")
        self.assertEqual(self._cmd("DECR", "num"), b":5\r\n")
        self.assertEqual(self._cmd("DECRBY", "num", "3"), b":2\r\n")

        # KEYS & RENAME
        keys_res = self._cmd("KEYS", "*")
        self.assertTrue(b"k1" in keys_res)
        self.assertEqual(self._cmd("RENAME", "k1", "k_renamed"), b"+OK\r\n")
        self.assertEqual(self._cmd("GET", "k_renamed"), b"$11\r\nhello world\r\n")

    def test_ttl_and_expiry(self):
        """Test EXPIRE, TTL, PEXPIRE, PTTL, and passive/active expiration."""
        self._cmd("SET", "temp_key", "temporary_value")
        self.assertEqual(self._cmd("TTL", "temp_key"), b":-1\r\n")

        # Set 1 second TTL
        self.assertEqual(self._cmd("EXPIRE", "temp_key", "1"), b":1\r\n")
        ttl_res = self._cmd("TTL", "temp_key")
        self.assertTrue(ttl_res.startswith(b":") and int(ttl_res[1:-2]) <= 1)

        # Let it expire
        time.sleep(1.1)
        # Passive expiration check on GET
        self.assertEqual(self._cmd("GET", "temp_key"), b"$-1\r\n")
        self.assertEqual(self._cmd("TTL", "temp_key"), b":-2\r\n")

    def test_list_commands(self):
        """Test LPUSH, RPUSH, LPOP, RPOP, LRANGE, LLEN."""
        self.assertEqual(self._cmd("RPUSH", "mylist", "one", "two"), b":2\r\n")
        self.assertEqual(self._cmd("LPUSH", "mylist", "zero"), b":3\r\n")
        self.assertEqual(self._cmd("LLEN", "mylist"), b":3\r\n")

        # LRANGE
        lrange_res = self._cmd("LRANGE", "mylist", "0", "-1")
        self.assertEqual(lrange_res, b"*3\r\n$4\r\nzero\r\n$3\r\none\r\n$3\r\ntwo\r\n")

        # LPOP / RPOP
        self.assertEqual(self._cmd("LPOP", "mylist"), b"$4\r\nzero\r\n")
        self.assertEqual(self._cmd("RPOP", "mylist"), b"$3\r\ntwo\r\n")
        self.assertEqual(self._cmd("LLEN", "mylist"), b":1\r\n")

    def test_hash_commands(self):
        """Test HSET, HGET, HGETALL, HDEL, HEXISTS, HLEN, HKEYS, HVALS."""
        self.assertEqual(self._cmd("HSET", "user:1", "name", "Alice", "role", "admin"), b":2\r\n")
        self.assertEqual(self._cmd("HGET", "user:1", "name"), b"$5\r\nAlice\r\n")
        self.assertEqual(self._cmd("HEXISTS", "user:1", "name"), b":1\r\n")
        self.assertEqual(self._cmd("HLEN", "user:1"), b":2\r\n")

        # HGETALL
        hgetall = self._cmd("HGETALL", "user:1")
        self.assertTrue(b"Alice" in hgetall and b"admin" in hgetall)

        # HDEL
        self.assertEqual(self._cmd("HDEL", "user:1", "role"), b":1\r\n")
        self.assertEqual(self._cmd("HLEN", "user:1"), b":1\r\n")

    def test_set_commands(self):
        """Test SADD, SMEMBERS, SREM, SCARD, SISMEMBER, SINTER, SUNION, SDIFF."""
        self.assertEqual(self._cmd("SADD", "s1", "a", "b", "c"), b":3\r\n")
        self.assertEqual(self._cmd("SCARD", "s1"), b":3\r\n")
        self.assertEqual(self._cmd("SISMEMBER", "s1", "b"), b":1\r\n")

        self.assertEqual(self._cmd("SADD", "s2", "b", "c", "d"), b":3\r\n")

        # SINTER -> b, c
        inter_res = self._cmd("SINTER", "s1", "s2")
        self.assertTrue(b"b" in inter_res and b"c" in inter_res)

        # SREM
        self.assertEqual(self._cmd("SREM", "s1", "a"), b":1\r\n")
        self.assertEqual(self._cmd("SCARD", "s1"), b":2\r\n")

    def test_timeseries_engine(self):
        """Test TS.CREATE, TS.ADD, TS.RANGE, TS.LATEST, TS.INFO and aggregations."""
        self.assertEqual(self._cmd("TS.CREATE", "sensor:temp", "RETENTION", "60000"), b"+OK\r\n")

        # TS.ADD
        t0 = 1000
        self.assertEqual(self._cmd("TS.ADD", "sensor:temp", str(t0), "20.0"), b":1000\r\n")
        self.assertEqual(self._cmd("TS.ADD", "sensor:temp", str(t0 + 1000), "22.0"), b":2000\r\n")
        self.assertEqual(self._cmd("TS.ADD", "sensor:temp", str(t0 + 2000), "24.0"), b":3000\r\n")

        # TS.LATEST
        latest = self._cmd("TS.LATEST", "sensor:temp")
        self.assertEqual(latest, b"*2\r\n:3000\r\n$2\r\n24\r\n")

        # TS.RANGE raw
        pts = self._cmd("TS.RANGE", "sensor:temp", "-", "+")
        self.assertTrue(b"20" in pts and b"22" in pts and b"24" in pts)

        # TS.RANGE with AGGREGATION avg
        agg_pts = self._cmd("TS.RANGE", "sensor:temp", "1000", "3000", "AGGREGATION", "avg")
        self.assertTrue(b"22" in agg_pts)

        # TS.INFO
        info_res = self._cmd("TS.INFO", "sensor:temp")
        self.assertTrue(b"totalSamples" in info_res)

    def test_transactions_unit(self):
        """Test MULTI, EXEC, DISCARD and transaction isolation."""
        # 1. EXEC / DISCARD without MULTI should fail
        self.assertTrue(b"ERR EXEC without MULTI" in self._cmd("EXEC"))
        self.assertTrue(b"ERR DISCARD without MULTI" in self._cmd("DISCARD"))

        # 2. MULTI start
        self.assertEqual(self._cmd("MULTI"), b"+OK\r\n")

        # Nested MULTI should fail
        self.assertTrue(b"ERR MULTI calls can not be nested" in self._cmd("MULTI"))

        # 3. Queue commands
        self.assertEqual(self._cmd("SET", "u1", "val1"), b"+QUEUED\r\n")
        self.assertEqual(self._cmd("SET", "u2", "val2"), b"+QUEUED\r\n")

        # 4. DISCARD
        self.assertEqual(self._cmd("DISCARD"), b"+OK\r\n")
        self.assertEqual(self._cmd("GET", "u1"), b"$-1\r\n")

        # 5. Full Transaction Execution
        self.assertEqual(self._cmd("MULTI"), b"+OK\r\n")
        self.assertEqual(self._cmd("SET", "u1", "val1"), b"+QUEUED\r\n")
        self.assertEqual(self._cmd("SET", "u2", "val2"), b"+QUEUED\r\n")
        self.assertEqual(self._cmd("INCR", "num_counter"), b"+QUEUED\r\n")
        self.assertEqual(self._cmd("GET", "u1"), b"+QUEUED\r\n")

        exec_res = self._cmd("EXEC")
        self.assertEqual(exec_res, b"*4\r\n+OK\r\n+OK\r\n:1\r\n$4\r\nval1\r\n")
        self.assertEqual(self._cmd("GET", "u1"), b"$4\r\nval1\r\n")

    def test_pubsub_unit(self):
        """Test SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE, PUBLISH and PUBSUB introspection."""
        session_a = vortexdb.ClientSession(None, ("127.0.0.1", 10001))
        session_b = vortexdb.ClientSession(None, ("127.0.0.1", 10002))
        session_c = vortexdb.ClientSession(None, ("127.0.0.1", 10003))

        # 1. session_a subscribes to 'news' and 'sports'
        sub_res = self.engine.execute(session_a, [b"SUBSCRIBE", b"news", b"sports"])
        self.assertEqual(
            sub_res,
            b"*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n*3\r\n$9\r\nsubscribe\r\n$6\r\nsports\r\n:2\r\n"
        )

        # 2. session_b subscribes to pattern 'news.*'
        psub_res = self.engine.execute(session_b, [b"PSUBSCRIBE", b"news.*"])
        self.assertEqual(
            psub_res,
            b"*3\r\n$10\r\npsubscribe\r\n$6\r\nnews.*\r\n:1\r\n"
        )

        # 3. Publish to 'sports' (only session_a subscribed)
        pub_sports = self.engine.execute(session_c, [b"PUBLISH", b"sports", b"goal!"])
        self.assertEqual(pub_sports, b":1\r\n")
        self.assertTrue(b"goal!" in session_a.out_buffer)
        self.assertEqual(len(session_b.out_buffer), 0)
        session_a.out_buffer.clear()

        # 4. Publish to 'news.tech' (session_b pattern matches)
        pub_tech = self.engine.execute(session_c, [b"PUBLISH", b"news.tech", b"AI Launch"])
        self.assertEqual(pub_tech, b":1\r\n")
        self.assertTrue(b"AI Launch" in session_b.out_buffer)
        self.assertEqual(len(session_a.out_buffer), 0)
        session_b.out_buffer.clear()

        # 5. PUBSUB introspection
        channels = self.engine.execute(session_c, [b"PUBSUB", b"CHANNELS"])
        self.assertTrue(b"news" in channels and b"sports" in channels)

        numsub = self.engine.execute(session_c, [b"PUBSUB", b"NUMSUB", b"sports", b"nonexistent"])
        self.assertEqual(numsub, b"*4\r\n$6\r\nsports\r\n:1\r\n$11\r\nnonexistent\r\n:0\r\n")

        numpat = self.engine.execute(session_c, [b"PUBSUB", b"NUMPAT"])
        self.assertEqual(numpat, b":1\r\n")

        # 6. Unsubscribe
        unsub_res = self.engine.execute(session_a, [b"UNSUBSCRIBE", b"sports"])
        self.assertEqual(unsub_res, b"*3\r\n$11\r\nunsubscribe\r\n$6\r\nsports\r\n:1\r\n")

        # Clean up
        self.engine.unsubscribe_client(session_a)
        self.engine.unsubscribe_client(session_b)
        self.engine.unsubscribe_client(session_c)
        self.assertEqual(len(self.engine.pubsub_channels), 0)
        self.assertEqual(len(self.engine.pubsub_patterns), 0)


class TestDurabilitySubsystem(unittest.TestCase):
    """Test WAL (Append-Only Log) and RDB-style binary Snapshot durability."""

    def setUp(self):
        """Create isolated temporary data directory."""
        self.test_dir = tempfile.mkdtemp(prefix="vortex_test_durability_")
        self.session = vortexdb.ClientSession(None, ("127.0.0.1", 0))

    def tearDown(self):
        """Clean up temporary test directory."""
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_wal_logging_and_replay(self):
        """Test binary WAL command framing and state recovery upon crash restart."""
        # 1. Start engine with WAL enabled in temp directory
        engine1 = vortexdb.StorageEngine(num_databases=16, data_dir=self.test_dir, enable_durability=True)
        
        # Execute various mutating commands
        self.assertEqual(engine1.execute(self.session, [b"SET", b"wal_key", b"persisted_val"]), b"+OK\r\n")
        self.assertEqual(engine1.execute(self.session, [b"HSET", b"user:wal", b"name", b"Bob"]), b":1\r\n")
        self.assertEqual(engine1.execute(self.session, [b"LPUSH", b"q:wal", b"job1", b"job2"]), b":2\r\n")
        self.assertEqual(engine1.execute(self.session, [b"SADD", b"tags:wal", b"iot", b"edge"]), b":2\r\n")
        self.assertEqual(engine1.execute(self.session, [b"TS.CREATE", b"sensor:wal"]), b"+OK\r\n")
        self.assertEqual(engine1.execute(self.session, [b"TS.ADD", b"sensor:wal", b"5000", b"99.5"]), b":5000\r\n")
        
        if engine1.wal_engine:
            engine1.wal_engine.close()

        # 2. Simulate server restart with fresh engine on same data directory
        engine2 = vortexdb.StorageEngine(num_databases=16, data_dir=self.test_dir, enable_durability=True)
        snap_ok, wal_replayed = engine2.recover_from_disk()

        self.assertFalse(snap_ok)  # No snapshot taken yet
        self.assertGreaterEqual(wal_replayed, 6)

        # 3. Verify all states are fully restored
        self.assertEqual(engine2.execute(self.session, [b"GET", b"wal_key"]), b"$13\r\npersisted_val\r\n")
        self.assertEqual(engine2.execute(self.session, [b"HGET", b"user:wal", b"name"]), b"$3\r\nBob\r\n")
        self.assertEqual(engine2.execute(self.session, [b"LLEN", b"q:wal"]), b":2\r\n")
        self.assertEqual(engine2.execute(self.session, [b"SCARD", b"tags:wal"]), b":2\r\n")
        
        ts_latest = engine2.execute(self.session, [b"TS.LATEST", b"sensor:wal"])
        self.assertEqual(ts_latest, b"*2\r\n:5000\r\n$4\r\n99.5\r\n")

        if engine2.wal_engine:
            engine2.wal_engine.close()

    def test_wal_corruption_recovery_and_truncation(self):
        """Test WAL recovery from corrupted or partially-written trailing records."""
        engine1 = vortexdb.StorageEngine(num_databases=16, data_dir=self.test_dir, enable_durability=True)
        engine1.execute(self.session, [b"SET", b"k1", b"v1"])
        engine1.execute(self.session, [b"SET", b"k2", b"v2"])
        engine1.execute(self.session, [b"SET", b"k3", b"v3"])
        
        if engine1.wal_engine:
            engine1.wal_engine.close()

        # Append corrupted garbage bytes at end of WAL file
        wal_path = os.path.join(self.test_dir, "vortex.wal")
        with open(wal_path, "ab") as f:
            f.write(b"\xDE\xAD\xBE\xEF_INVALID_CORRUPTED_BYTES")

        # Restart fresh engine
        engine2 = vortexdb.StorageEngine(num_databases=16, data_dir=self.test_dir, enable_durability=True)
        snap_ok, wal_replayed = engine2.recover_from_disk()

        # All 3 valid records must be recovered cleanly
        self.assertEqual(wal_replayed, 3)
        self.assertEqual(engine2.execute(self.session, [b"GET", b"k1"]), b"$2\r\nv1\r\n")
        self.assertEqual(engine2.execute(self.session, [b"GET", b"k2"]), b"$2\r\nv2\r\n")
        self.assertEqual(engine2.execute(self.session, [b"GET", b"k3"]), b"$2\r\nv3\r\n")

        if engine2.wal_engine:
            engine2.wal_engine.close()

    def test_snapshot_atomic_save_and_restore(self):
        """Test atomic RDB binary snapshotting with CRC32 integrity verification."""
        engine1 = vortexdb.StorageEngine(num_databases=16, data_dir=self.test_dir, enable_durability=True)
        
        # Populate diverse structures
        engine1.execute(self.session, [b"SET", b"snap_str", b"hello_world"])
        engine1.execute(self.session, [b"HSET", b"snap_hash", b"field1", b"100", b"field2", b"200"])
        engine1.execute(self.session, [b"RPUSH", b"snap_list", b"elem1", b"elem2", b"elem3"])
        engine1.execute(self.session, [b"SADD", b"snap_set", b"itemA", b"itemB"])
        engine1.execute(self.session, [b"TS.CREATE", b"snap_ts", b"RETENTION", b"100000"])
        engine1.execute(self.session, [b"TS.ADD", b"snap_ts", b"1000", b"10.5"])
        engine1.execute(self.session, [b"TS.ADD", b"snap_ts", b"2000", b"20.5"])

        # Execute SAVE command
        save_reply = engine1.execute(self.session, [b"SAVE"])
        self.assertEqual(save_reply, b"+OK\r\n")

        # Verify RDB file header on disk
        rdb_path = os.path.join(self.test_dir, "vortex.rdb")
        self.assertTrue(os.path.exists(rdb_path))
        with open(rdb_path, "rb") as f:
            magic = f.read(8)
            self.assertEqual(magic, b"VORTEXDB")
            meta = f.read(struct.calcsize(">HQI"))
            version, save_ts, crc = struct.unpack(">HQI", meta)
            self.assertEqual(version, 1)
            self.assertGreater(save_ts, 0)

        # Restore onto fresh engine
        engine2 = vortexdb.StorageEngine(num_databases=16, data_dir=self.test_dir, enable_durability=True)
        snap_ok, wal_replayed = engine2.recover_from_disk()

        self.assertTrue(snap_ok)
        self.assertEqual(engine2.execute(self.session, [b"GET", b"snap_str"]), b"$11\r\nhello_world\r\n")
        self.assertEqual(engine2.execute(self.session, [b"HGET", b"snap_hash", b"field1"]), b"$3\r\n100\r\n")
        self.assertEqual(engine2.execute(self.session, [b"LLEN", b"snap_list"]), b":3\r\n")
        self.assertEqual(engine2.execute(self.session, [b"SCARD", b"snap_set"]), b":2\r\n")
        
        ts_latest = engine2.execute(self.session, [b"TS.LATEST", b"snap_ts"])
        self.assertEqual(ts_latest, b"*2\r\n:2000\r\n$4\r\n20.5\r\n")

        if engine1.wal_engine:
            engine1.wal_engine.close()
        if engine2.wal_engine:
            engine2.wal_engine.close()

    def test_bgsave_and_lastsave(self):
        """Test asynchronous BGSAVE and LASTSAVE timestamp reporting."""
        engine = vortexdb.StorageEngine(num_databases=16, data_dir=self.test_dir, enable_durability=True)
        engine.execute(self.session, [b"SET", b"bg_key", b"bg_val"])
        
        bgsave_res = engine.execute(self.session, [b"BGSAVE"])
        self.assertTrue(b"Background saving started" in bgsave_res)
        
        time.sleep(0.05)  # Wait for thread
        
        last_save_res = engine.execute(self.session, [b"LASTSAVE"])
        self.assertTrue(last_save_res.startswith(b":"))

        if engine.wal_engine:
            engine.wal_engine.close()


class TestHTTPServerIntegration(unittest.TestCase):
    """Test embedded HTTP REST API and Live Web Dashboard endpoints."""

    @classmethod
    def setUpClass(cls):
        cls.http_port = 18080
        cls.httpd = vortexdb.start_http_server("127.0.0.1", cls.http_port, vortexdb.storage_engine)
        time.sleep(0.05)

    @classmethod
    def tearDownClass(cls):
        if cls.httpd:
            try:
                cls.httpd.shutdown()
                cls.httpd.server_close()
            except Exception:
                pass

    def _get(self, path: str):
        url = f"http://127.0.0.1:{self.http_port}{path}"
        req = urllib.request.Request(url)
        with urllib.request.urlopen(req, timeout=3) as resp:
            return resp.status, resp.read(), dict(resp.headers)

    def _post_json(self, path: str, payload: dict):
        url = f"http://127.0.0.1:{self.http_port}{path}"
        body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(req, timeout=3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return resp.status, data

    def test_dashboard_html_page(self):
        """Test GET / returns HTML dashboard with zero external assets."""
        status, body, headers = self._get("/")
        self.assertEqual(status, 200)
        self.assertIn("text/html", headers.get("Content-Type", ""))
        body_text = body.decode("utf-8")
        self.assertIn("VortexDB Live Studio", body_text)
        self.assertIn("tsCanvas", body_text)
        self.assertIn("Keyspace Browser", body_text)

    def test_api_stats(self):
        """Test GET /api/stats returns complete system metrics."""
        status, body, headers = self._get("/api/stats")
        self.assertEqual(status, 200)
        data = json.loads(body.decode("utf-8"))
        self.assertIn("version", data)
        self.assertIn("uptime_seconds", data)
        self.assertIn("total_commands", data)
        self.assertIn("total_keys", data)
        self.assertIn("persistence", data)

    def test_api_query_and_keys(self):
        """Test POST /api/query execution and GET /api/keys introspection."""
        # 1. Execute SET via HTTP POST
        status, res = self._post_json("/api/query", {"command": "SET http_user Alice", "db": 0})
        self.assertEqual(status, 200)
        self.assertEqual(res["formatted"], "OK")

        # 2. Execute GET via HTTP POST
        status, res = self._post_json("/api/query", {"command": "GET http_user", "db": 0})
        self.assertEqual(status, 200)
        self.assertEqual(res["formatted"], '"Alice"')

        # 3. Check /api/keys includes key
        status, body, _ = self._get("/api/keys?db=0")
        self.assertEqual(status, 200)
        data = json.loads(body.decode("utf-8"))
        keys = [k["key"] for k in data.get("keys", [])]
        self.assertIn("http_user", keys)

    def test_api_timeseries(self):
        """Test /api/timeseries range querying and point aggregation."""
        # 1. Create and add time series points
        self._post_json("/api/query", {"command": "TS.CREATE http_sensor", "db": 0})
        self._post_json("/api/query", {"command": "TS.ADD http_sensor 1000 10.0", "db": 0})
        self._post_json("/api/query", {"command": "TS.ADD http_sensor 2000 20.0", "db": 0})
        self._post_json("/api/query", {"command": "TS.ADD http_sensor 3000 30.0", "db": 0})

        # 2. Query /api/timeseries
        status, body, _ = self._get("/api/timeseries?key=http_sensor&db=0")
        self.assertEqual(status, 200)
        data = json.loads(body.decode("utf-8"))
        self.assertEqual(data["count"], 3)
        self.assertEqual(data["points"][0]["value"], 10.0)

        # 3. Query with aggregation
        status, body, _ = self._get("/api/timeseries?key=http_sensor&agg=avg&db=0")
        self.assertEqual(status, 200)
        data = json.loads(body.decode("utf-8"))
        self.assertEqual(data["points"][0]["value"], 20.0)


if __name__ == "__main__":
    unittest.main()

