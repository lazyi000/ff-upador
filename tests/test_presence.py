"""Testes do presence.py com um modulo 'lv' falso e socket UDP real em loopback.

Roda com: python -m unittest discover -s tests -v
"""

import asyncio
import socket
import struct
import sys
import threading
import time
import types
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


async def _fake_layouts_from_mask(mask):
    ru = [int(c) for c in str(mask).strip()]
    nr = [c for c in ru if c != 2]
    return ru, nr


async def _fake_build_packet(msg_key, layout, send_option, cmd, order_id, flags, content, key, encrypted=True):
    header = struct.pack("<BHHBHHB", msg_key, cmd, order_id or 0, flags, len(content), send_option, layout[0] if layout else 0)
    return header + content


def _install_fake_lv():
    mod = types.ModuleType("lv")
    mod.layouts_from_mask = _fake_layouts_from_mask
    mod.build_packet = _fake_build_packet
    sys.modules["lv"] = mod


_install_fake_lv()
import presence as P  # noqa: E402


def _udp_pair():
    tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    tx.bind(("127.0.0.1", 0))
    tx.setblocking(False)
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.bind(("127.0.0.1", 0))
    rx.setblocking(False)
    return tx, rx, rx.getsockname()[1]


def _drain(rx):
    out = []
    while True:
        try:
            data, _addr = rx.recvfrom(4096)
        except BlockingIOError:
            return out
        key, cmd, order, flags, length, send_option, layout0 = struct.unpack_from("<BHHBHHB", data, 0)
        out.append({"key": key, "cmd": cmd, "order": order, "flags": flags,
                    "length": length, "send_option": send_option, "layout0": layout0})


class PresenceStateTests(unittest.TestCase):
    def setUp(self):
        P._state = P.PresenceState()
        P._PROTO = None
        P.force_min_match_time(120)

    def test_never_completes_before_join_and_120s(self):
        self.assertFalse(P.should_close_match(False, time.time() - 500))
        self.assertFalse(P.should_close_match(True, time.time() - 10))
        self.assertFalse(P.mark_match_completed())
        P.on_match_joined("01234")
        self.assertFalse(P.mark_match_completed())
        self.assertFalse(P.should_close_match(True, time.time() - 119))
        self.assertTrue(P.should_close_match(True, time.time() - 121, time.time()))
        self.assertTrue(P.mark_match_completed())
        self.assertTrue(P._state.completed)

    def test_stale_gate_does_not_leak_into_next_match(self):
        self.assertTrue(P.should_close_match(True, time.time() - 121))
        self.assertTrue(P.mark_match_completed())
        P.on_match_joined("01234")
        self.assertFalse(P.should_close_match(True, time.time() - 5))
        self.assertFalse(P.mark_match_completed())

    def test_should_close_alone_wakes_the_simulator(self):
        # chamador nunca chamou on_match_joined(); so usa should_close_match
        self.assertFalse(P._state.joined)
        self.assertTrue(P.should_close_match(True, time.time() - 130, time.time()))
        self.assertTrue(P._state.joined)
        self.assertTrue(P.mark_match_completed())

    def test_force_min_match_time(self):
        self.assertEqual(P.force_min_match_time(0), 0.0)
        P.on_match_joined("01234")
        self.assertTrue(P.mark_match_completed())
        self.assertEqual(P.force_min_match_time(120), 120.0)


class PresenceSimulatorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        P._state = P.PresenceState()
        P._PROTO = None
        P.force_min_match_time(120)
        P.MIN_INTERVAL_SECONDS = 0.05
        P.MAX_INTERVAL_SECONDS = 0.08
        P.PACKET_GAP_RANGE = (0.001, 0.002)

    async def test_sends_heartbeat_ack_movement_and_action(self):
        tx, rx, port = _udp_pair()
        P.on_match_joined("01234")
        stop = asyncio.Event()
        task = asyncio.create_task(
            P.activity_simulator(tx, "127.0.0.1", port, bytes(range(16)), "01234", stop)
        )
        await asyncio.sleep(0.45)
        stop.set()
        await task
        packets = _drain(rx)
        tx.close()
        rx.close()

        cmds = [p["cmd"] for p in packets]
        self.assertIn(3, cmds)       # heartbeat (UDP_PING)
        self.assertIn(2, cmds)       # ACK
        self.assertIn(2001, cmds)    # movimento
        self.assertIn(204, cmds)     # acao (a cada 2 ciclos)
        # ordem do primeiro ciclo
        self.assertEqual(cmds[:3], [3, 2, 2001])
        # heartbeat e plain (flags 0), ack/movimento sao encrypted (flags 1)
        first = {p["cmd"]: p for p in packets[:4]}
        self.assertEqual(first[3]["flags"], 0)
        self.assertEqual(first[2]["flags"], 1)
        self.assertEqual(first[3]["send_option"], 0)
        self.assertEqual(first[3]["layout0"], 0)  # nr layout (sem orderId)

    async def test_waits_for_join_before_sending(self):
        tx, rx, port = _udp_pair()
        stop = asyncio.Event()
        task = asyncio.create_task(
            P.activity_simulator(tx, "127.0.0.1", port, bytes(range(16)), "01234", stop)
        )
        await asyncio.sleep(0.2)
        self.assertEqual(_drain(rx), [])
        P.on_match_joined("01234")
        await asyncio.sleep(0.25)
        stop.set()
        await task
        self.assertTrue(len(_drain(rx)) > 0)
        tx.close()
        rx.close()

    async def test_threading_event_stops_fast(self):
        tx, rx, port = _udp_pair()
        stop = threading.Event()
        task = asyncio.create_task(
            P.activity_simulator(tx, "127.0.0.1", port, bytes(range(16)), "01234", stop)
        )
        await asyncio.sleep(0.05)
        t0 = time.monotonic()
        stop.set()
        await task
        self.assertLess(time.monotonic() - t0, 0.4)
        tx.close()
        rx.close()


if __name__ == "__main__":
    unittest.main()
