"""Synthetic public feed bursts on the same event loop as the collector."""

import asyncio
import unittest
from unittest.mock import Mock, patch

from fertile_finance.data_layer import frame_queue, hyperliquid_transport
from fertile_finance.data_layer.frame_queue import FrameBacklog, FrameQueue


class PublicFrameQueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_connection_lost_or_queue_overflowed_before_reader_resumed(self):
        for failure in ("overflow", "closed", "reconnecting"):
            with self.subTest(failure=failure):
                session = hyperliquid_transport._NautilusSession(RuntimeError)
                client = Mock()
                self.enterContext(patch.object(session, "_client", client))
                client.is_closed.return_value = False
                client.is_reconnecting.return_value = False
                waiting = asyncio.create_task(session.receive())
                await asyncio.sleep(0)
                self.assertFalse(waiting.done())
                session._on_message(b"first")
                if failure == "overflow":
                    for _ in range(512):
                        session._on_message(b"next")
                else:
                    getattr(client, "is_" + failure).return_value = True
                with self.assertRaises(hyperliquid_transport.SessionLost):
                    await waiting

    async def test_aggregate_limit_releases_bytes_and_failure_is_sticky(self):
        queue = FrameQueue(512, 1024 * 1024, 45)
        payload = b"z" * (1024 * 1024)
        for _ in range(16):
            queue.enqueue(payload)
        self.assertIs((await queue.get())[1], payload)
        queue.enqueue(payload)
        self.assertFalse(queue.failed)
        queue.enqueue(b"x")
        for _ in range(2):
            with self.assertRaises(FrameBacklog):
                await queue.get()

    async def test_message_and_count_limits_apply_independently(self):
        for burst in ((b"12345",), (b"1", b"2", b"3")):
            with self.subTest(burst=burst):
                queue = FrameQueue(2, 4, 30)
                for item in burst:
                    queue.enqueue(item)
                with self.assertRaises(FrameBacklog):
                    await queue.get()

    async def test_monotonic_queue_age_and_original_receive_time(self):
        with patch.object(frame_queue, "time") as clock:
            clock.time_ns.side_effect = [100, 101]
            clock.monotonic_ns.return_value = 9
            queue = FrameQueue(256, 10, 30)
            queue.enqueue(b"one")
            queue.enqueue(b"two")
            clock.monotonic_ns.return_value = 30_000_000_008
            self.assertEqual(await queue.get(), (100, b"one"))
            clock.monotonic_ns.return_value += 1
            with self.assertRaises(FrameBacklog):
                await queue.get()
