# presence.py - presenca ativa (anti-AFK) para a partida UDP do upador.
#
# API publica:
#   activity_simulator(sock, ip, port, key_bytes, match_code, stop_event, require_join=True)
#   send_alive_heartbeat / send_presence_ack / send_movement_dummy / send_action_dummy
#   on_match_joined(match_code) / force_min_match_time(min_seconds=120)
#   should_close_match(joined, start_time, last_activity) / mark_match_completed()
#
# Depende so de build_packet() e layouts_from_mask() do modulo do upador
# (lv.py por padrao; FF_PROTO_MODULE sobrescreve o nome do modulo).

from __future__ import annotations

import asyncio
import importlib
import inspect
import os
import random
import struct
import sys
import time
from dataclasses import dataclass, field
from typing import Any, Optional, Sequence

# --- protocolo -------------------------------------------------------------
HEARTBEAT_KEYS = (0x66, 0x6D, 0x69, 0x6C, 0x6B, 0x6E, 0x6F, 0x70)
HEARTBEAT_CMD = 3                  # UDP_PING
ACK_KEY = 0x68
ACK_CMD = 2                        # UDP_ACK
ACK_CONTENT = b"\x01\x00"
MOVE_KEY = 0x67
MOVE_CMD = 2001                    # UDP_PLAYER_STATE_SYNC
ACTION_KEY = 0x62
ACTION_CMD = 204                   # RUDP_PLAYER_DO_ACTION
ACTION_IDS = (1, 2, 3, 4, 5, 6, 7, 8)

SEND_OPTION_UDP = 0
SEND_OPTION_RUDP = 2
FLAG_PLAIN = 0
FLAG_ENCRYPTED = 1

# --- cadencia --------------------------------------------------------------
MIN_INTERVAL_SECONDS = 2.0
MAX_INTERVAL_SECONDS = 3.5
PACKET_GAP_RANGE = (0.04, 0.18)
ACTION_EVERY_CYCLES = 2
MIN_MATCH_SECONDS = 120.0
FIRST_ORDER_ID = 2                 # 0 e 1 sao usados por thunder/sharma


@dataclass
class PresenceState:
    joined: bool = False
    completed: bool = False
    match_code: Optional[str] = None
    joined_at: Optional[float] = None
    gate_start: Optional[float] = None
    min_seconds: float = MIN_MATCH_SECONDS
    last_activity: Optional[float] = None
    cycles: int = 0
    errors: int = 0
    ping_idx: int = 0
    order_id: int = FIRST_ORDER_ID
    move_seq: int = 0
    action_seq: int = 0
    pos: list[float] = field(default_factory=lambda: [0.0, 100.0, 0.0])
    yaw: float = 0.0

    def reset_for_match(self, match_code: Any, now: float) -> None:
        self.joined = True
        self.completed = False
        self.match_code = str(match_code)
        self.joined_at = now
        self.gate_start = None
        self.last_activity = now
        self.cycles = 0
        self.errors = 0
        self.ping_idx = 0
        self.order_id = FIRST_ORDER_ID
        self.move_seq = 0
        self.action_seq = 0
        self.pos = [random.uniform(-4000.0, 4000.0), 100.0, random.uniform(-4000.0, 4000.0)]
        self.yaw = random.uniform(-180.0, 180.0)


_state = PresenceState()


# --- modulo do upador ------------------------------------------------------
_PROTO: Any = None
_PROTO_ATTRS = ("build_packet", "layouts_from_mask")


def _proto() -> Any:
    """Acha o modulo do upador (lv.py, __main__ ou FF_PROTO_MODULE)."""
    global _PROTO
    if _PROTO is not None:
        return _PROTO
    preferred = os.getenv("FF_PROTO_MODULE") or "lv"
    for name in (preferred, "lv", "__main__"):
        mod = sys.modules.get(name)
        if mod is not None and all(hasattr(mod, attr) for attr in _PROTO_ATTRS):
            _PROTO = mod
            return mod
    try:
        mod = importlib.import_module(preferred)
    except Exception as exc:
        raise RuntimeError(
            f"presence: modulo '{preferred}' nao encontrado; defina FF_PROTO_MODULE"
        ) from exc
    if not all(hasattr(mod, attr) for attr in _PROTO_ATTRS):
        raise RuntimeError(
            f"presence: modulo '{preferred}' nao expoe build_packet/layouts_from_mask"
        )
    _PROTO = mod
    return mod


async def _layouts(match_code: Any) -> tuple[Sequence[int], Sequence[int]]:
    return await _proto().layouts_from_mask(match_code)


def _elapsed(ts: Optional[float]) -> Optional[float]:
    if ts is None:
        return None
    now = time.time() if ts > 1e9 else time.monotonic()
    return max(0.0, now - float(ts))


# --- estado da partida -----------------------------------------------------
def on_match_joined(match_code: Any) -> bool:
    _state.reset_for_match(match_code, time.monotonic())
    return True


def force_min_match_time(min_seconds: float = 120) -> float:
    _state.min_seconds = max(0.0, float(min_seconds))
    return _state.min_seconds


def should_close_match(joined: bool, start_time: Optional[float], last_activity: Optional[float] = None) -> bool:
    if not joined or start_time is None:
        _state.gate_start = None
        return False
    if not _state.joined or _state.joined_at is None:
        _state.joined = True
        _state.joined_at = start_time
    elapsed = _elapsed(start_time)
    if elapsed is None or elapsed < _state.min_seconds:
        _state.gate_start = None
        return False
    _state.gate_start = start_time
    if last_activity is not None:
        _state.last_activity = time.monotonic()
    return True


def mark_match_completed() -> bool:
    stamps = [t for t in (_state.joined_at, _state.gate_start) if t is not None]
    if not _state.joined or not stamps:
        return False
    if max(_elapsed(t) or 0.0 for t in stamps) < _state.min_seconds:
        return False
    _state.completed = True
    _state.last_activity = time.monotonic()
    return True


# --- envio -----------------------------------------------------------------
async def _sendto(sock: Any, data: bytes, ip: str, port: int) -> int:
    loop = asyncio.get_running_loop()
    try:
        await loop.sock_sendto(sock, data, (ip, int(port)))
    except NotImplementedError:
        sock.sendto(data, (ip, int(port)))
    return len(data)


async def send_alive_heartbeat(sock: Any, ip: str, port: int, key_bytes: bytes, match_code: Any) -> int:
    key = HEARTBEAT_KEYS[_state.ping_idx % len(HEARTBEAT_KEYS)]
    _state.ping_idx += 1
    _ru, nr = await _layouts(match_code)
    counter = int(time.time() * 1000) & 0xFFFFFFFF
    content = struct.pack("<I", counter) + b"\x00\x00\x00"
    packet = await _proto().build_packet(
        key, nr, SEND_OPTION_UDP, HEARTBEAT_CMD, None, FLAG_PLAIN, content, key_bytes, encrypted=False
    )
    return await _sendto(sock, packet, ip, port)


async def send_presence_ack(sock: Any, ip: str, port: int, key_bytes: bytes, match_code: Any) -> int:
    _ru, nr = await _layouts(match_code)
    packet = await _proto().build_packet(
        ACK_KEY, nr, SEND_OPTION_UDP, ACK_CMD, None, FLAG_ENCRYPTED, ACK_CONTENT, key_bytes
    )
    return await _sendto(sock, packet, ip, port)


async def send_movement_dummy(sock: Any, ip: str, port: int, key_bytes: bytes, match_code: Any) -> int:
    _ru, nr = await _layouts(match_code)
    _state.move_seq += 1
    pos = _state.pos
    pos[0] += random.uniform(-40.0, 40.0)
    pos[1] = 100.0 + random.uniform(-3.0, 3.0)
    pos[2] += random.uniform(-40.0, 40.0)
    _state.yaw = (_state.yaw + random.uniform(-25.0, 25.0) + 180.0) % 360.0 - 180.0
    ts_ms = int(time.time() * 1000) & 0xFFFFFFFF
    # corpo default (24 B): seq u32 | ts u32 | x f32 | y f32 | z f32 | yaw f32
    body = struct.pack(
        "<IIffff", _state.move_seq & 0xFFFFFFFF, ts_ms, pos[0], pos[1], pos[2], _state.yaw
    )
    packet = await _proto().build_packet(
        MOVE_KEY, nr, SEND_OPTION_UDP, MOVE_CMD, None, FLAG_ENCRYPTED, body, key_bytes
    )
    return await _sendto(sock, packet, ip, port)


def _encode_varint(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        out.append(byte | 0x80 if value else byte)
        if not value:
            return bytes(out)


async def send_action_dummy(sock: Any, ip: str, port: int, key_bytes: bytes, match_code: Any) -> int:
    ru, _nr = await _layouts(match_code)
    _state.action_seq += 1
    action_id = random.choice(ACTION_IDS)
    ts_ms = int(time.time() * 1000) & 0xFFFFFFFF
    # corpo default (8 B): protobuf-ish varint, campo 1 = action_id, campo 2 = ts_ms
    body = b"\x08" + _encode_varint(action_id) + b"\x10" + _encode_varint(ts_ms)
    order = _state.order_id & 0xFFFF
    _state.order_id = (order + 1) & 0xFFFF
    packet = await _proto().build_packet(
        ACTION_KEY, ru, SEND_OPTION_RUDP, ACTION_CMD, order, FLAG_ENCRYPTED, body, key_bytes
    )
    return await _sendto(sock, packet, ip, port)


# --- loop ------------------------------------------------------------------
def _is_set(ev: Any) -> bool:
    return ev is not None and bool(getattr(ev, "is_set", lambda: False)())


async def _sleep_or_stop(ev: Any, timeout: float) -> bool:
    """Dorme ate `timeout`; devolve True se o stop_event disparou antes."""
    if timeout <= 0:
        return _is_set(ev)
    if ev is None:
        await asyncio.sleep(timeout)
        return False
    wait = getattr(ev, "wait", None)
    if wait is not None and inspect.iscoroutinefunction(wait):
        try:
            await asyncio.wait_for(ev.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False
    # threading.Event ou outro event sincrono: polling curto, sem thread extra
    deadline = time.monotonic() + timeout
    while not _is_set(ev):
        left = deadline - time.monotonic()
        if left <= 0:
            return False
        await asyncio.sleep(min(0.1, left))
    return True


async def activity_simulator(
    sock: Any,
    ip: str,
    port: int,
    key_bytes: bytes,
    match_code: Any,
    stop_event: Any,
    require_join: bool = True,
) -> None:
    """Manda heartbeat + ACK + movimento dummy a cada 2,0..3,5 s (jitter)
    depois do JOIN_MATCH, e action dummy a cada ACTION_EVERY_CYCLES ciclos.
    Sai quando stop_event for setado."""
    while not _is_set(stop_event):
        if require_join and not _state.joined:
            if await _sleep_or_stop(stop_event, 0.1):
                break
            continue
        started = time.monotonic()
        _state.cycles += 1
        try:
            await send_alive_heartbeat(sock, ip, port, key_bytes, match_code)
            if await _sleep_or_stop(stop_event, random.uniform(*PACKET_GAP_RANGE)):
                break
            await send_presence_ack(sock, ip, port, key_bytes, match_code)
            if await _sleep_or_stop(stop_event, random.uniform(*PACKET_GAP_RANGE)):
                break
            await send_movement_dummy(sock, ip, port, key_bytes, match_code)
            if _state.cycles % ACTION_EVERY_CYCLES == 0:
                if await _sleep_or_stop(stop_event, random.uniform(*PACKET_GAP_RANGE)):
                    break
                await send_action_dummy(sock, ip, port, key_bytes, match_code)
            _state.last_activity = time.monotonic()
        except Exception:
            _state.errors += 1
        period = random.uniform(MIN_INTERVAL_SECONDS, MAX_INTERVAL_SECONDS)
        remain = period - (time.monotonic() - started)
        if remain > 0 and await _sleep_or_stop(stop_event, remain):
            break
