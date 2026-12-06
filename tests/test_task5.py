"""Run from Rdt with python3.11 tests/test_task5.py."""
from collections import Counter, deque
import io
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from test_task1 import config, run_transfer, segment, trace_rows
import test_task4
from rdtReceiver import Receiver
from rdtSender import Sender
from segment import RDTSegment


class ProtocolRules(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(segment, "_traceOut", io.StringIO()))
        self.enterContext(patch.object(segment, "_traceStart", None))

    def test_modular_windows_and_endpoint_limits(self):
        with patch.object(config, "SEQ_BITS", 3):
            self.assertEqual([segment.inWindow(x, 6, 4) for x in (6, 7, 0, 1, 2, 5)],
                             [True, True, True, True, False, False])
            self.assertEqual((segment.windowLimit("gbn"), segment.windowLimit("sr")), (7, 4))
            for endpoint in (Sender, Receiver):
                with patch.object(config, "WINDOW", 4):
                    for protocol in ("gbn", "sr"):
                        self.assertEqual(endpoint(Mock(), None, protocol).window, 4)
                with patch.object(config, "WINDOW", 5):
                    with self.assertRaisesRegex(SystemExit, "sr.*at most 4"):
                        endpoint(Mock(), None, "sr")
                    self.assertEqual(endpoint(Mock(), None, "gbn").window, 5)
        with patch.object(config, "SEQ_BITS", 4):
            self.assertEqual((segment.windowLimit("gbn"), segment.windowLimit("sr")), (15, 8))

    def test_individual_timers_and_progress(self):
        clock = self.enterContext(patch("rdtSender.time.monotonic", return_value=10.0))
        sock = Mock()
        sender = Sender(sock, None, "sr")

        def ack(n, room=4):
            with sender.lock:
                sender._processAck(RDTSegment(ackNum=n, flags=segment.FLAG_ACK, rcvWin=room))

        deadlines = []
        for i in range(3):
            clock.return_value = 10 + i * .02
            self.assertTrue(sender.send(bytes([i])))
            deadlines.append(clock.return_value + config.RTO_INIT)
        segs = [sender.buf.get(i) for i in range(3)]
        self.assertEqual([s.deadline for s in segs], deadlines)
        # Slot 3 is reserved, but send() has not yet obtained the sender lock.
        reserved = RDTSegment(seqNum=3)
        self.assertTrue(sender.buf.putNext(reserved, timeout=0))
        ack(3, 0)
        self.assertFalse(reserved.acked)
        self.assertEqual(sender.buf.limit, 4)
        ack(2)
        self.assertEqual((sender.buf.base, segs[2].deadline, segs[2].acked), (0, None, True))
        self.assertEqual([s.acked for s in segs[:2]], [False, False])
        self.assertEqual(sender.giveUpAt, clock.return_value + sender.noProgressLimit)
        progress = sender.giveUpAt
        clock.return_value = deadlines[0]
        ack(2, 0)
        self.assertEqual((sender.giveUpAt, sender.buf.limit), (progress, 0))
        with sender.lock:
            sender._checkTimeout()
        self.assertEqual([RDTSegment.unpack(c.args[0]).seqNum for c in sock.sendto.call_args_list],
                         [0, 1, 2, 0])
        self.assertEqual([s.deadline for s in segs], [deadlines[0] + config.RTO_INIT, deadlines[1], None])
        ack(0)
        self.assertEqual(sender.buf.base, 1)
        ack(1)
        self.assertEqual(sender.buf.base, 3)
        self.assertIsNone(sender.giveUpAt)
        self.assertIs(sender.buf.get(3), reserved)

    def test_receiver_windows_and_physical_gaps(self):
        self.enterContext(patch.object(config, "SEQ_BITS", 3))
        self.enterContext(patch.object(config, "WINDOW", 3))
        self.enterContext(patch.object(config, "RCV_BUF", 3))
        rx = Receiver(Mock(), None, "sr")

        def accept(wire):
            with rx.buf.cv:
                return rx._acceptSr(RDTSegment(seqNum=wire, payload=bytes([wire])), rx.buf.firstEmpty())

        self.assertIsNone(accept(7))  # No previous cycle before logical zero.
        for i in range(6):
            self.assertEqual(accept(i), i)
            self.assertEqual(rx.receive(), bytes([i]))
        self.assertIsNone(accept(2))  # Neither the current nor previous window.
        self.assertEqual(accept(0), 8)
        self.assertEqual(accept(0), 8)
        self.assertEqual(accept(7), 7)
        self.assertIsNone(rx.buf.getNext(timeout=0))
        self.assertEqual(rx.buf.freeSlots(), 0)
        self.assertEqual(accept(6), 6)  # The reserved gap still fits.
        self.assertEqual(accept(6), 6)  # Now in the previous window.
        self.assertEqual(accept(1), 8)  # Valid future index 9 cannot fit. Only ACK accepted 8.
        self.assertEqual([rx.receive() for _ in range(3)], [b"\x06", b"\x07", b"\x00"])
        self.assertEqual(rx.buf.base, 9)
        self.assertEqual(accept(1), 9)
        self.assertIn("seq=6 reason=dup", segment._traceOut.getvalue())


class Transfers(unittest.TestCase):
    def sender_trace(self, rows, protocol, modulus, window, count):
        # Rebuild absolute state without using the implementation's mapping helpers.
        base = end = 0
        acked = set()
        retries = deque()
        last_send = {}
        data_ack_ms = None
        closed_idle_ms = None
        fin_started = False
        stats = Counter()
        timeout_example = None
        for i, r in enumerate(rows):
            ev, flags = r["ev"], r.get("flags")
            ms = int(r["t_ms"])
            if retries:
                self.assertEqual((ev, flags), ("SEND", "0x0"))
            if ev in ("SEND", "RECV"):
                self.assertEqual(int(r["base"]), base)
                self.assertTrue(0 <= int(r["win"]) <= window)
                self.assertEqual(int(r["next"]), end + int(ev == "SEND" and flags == "0x0" and not retries))
            if ev == "SEND" and flags == "0x0":
                self.assertFalse(fin_started)
                if retries:
                    index = retries.popleft()
                    stats["retries"] += 1
                else:
                    index = end
                    if (closed_idle_ms is not None and int(r["win"]) == 0
                            and ms - closed_idle_ms >= 1000 * config.PERSIST - 1):
                        self.assertEqual(base, end)
                        stats["probes"] += 1
                    closed_idle_ms = None
                    end += 1
                    self.assertLessEqual(end - base, window)
                self.assertEqual(int(r["seq"]), index % modulus)
                last_send[index] = ms
            elif ev == "TIMEOUT":
                if fin_started:
                    stats["fin_timeouts"] += 1
                    self.assertEqual((int(r["base"]), int(r["next"]), int(r["seq"])),
                                     (count, count, count % modulus))
                    self.assertEqual((rows[i+1]["ev"], rows[i+1]["flags"]), ("SEND", "0x2"))
                    continue
                self.assertEqual((int(r["base"]), int(r["next"])), (base, end))
                candidates = [j for j in range(base, end) if j % modulus == int(r["seq"])]
                self.assertEqual(len(candidates), 1)
                index = candidates[0]
                self.assertNotIn(index, acked)
                if protocol == "sr":
                    self.assertGreaterEqual(ms - last_send[index], 1000 * config.RTO_INIT - 1)
                    retries.append(index)
                else:
                    self.assertEqual(index, base)
                    retries.extend(range(base, end))
                if end - base > 1 and timeout_example is None:
                    timeout_example = i
                stats["timeouts"] += 1
            elif ev == "RECV" and flags == "0x1" and not fin_started:
                for index in range(base, end):
                    if index % modulus == int(r["ack"]):
                        if protocol == "gbn":
                            base = index + 1
                        else:
                            acked.add(index)
                            while base in acked:
                                acked.remove(base)
                                base += 1
                        if base == count and data_ack_ms is None:
                            data_ack_ms = ms
                        break
                if base == end and int(r["win"]) == 0:
                    if closed_idle_ms is None:
                        closed_idle_ms = ms
                else:
                    closed_idle_ms = None
            elif ev == "SEND" and flags == "0x2":
                self.assertEqual((base, end, int(r["seq"]), int(r["len"])), (count, count, count % modulus, 0))
                fin_started = True
                stats["fin"] += 1
        self.assertFalse(retries)
        self.assertEqual((base, end), (count, count))
        self.assertGreater(stats["fin"], 0)
        self.assertEqual(stats["fin"], 1 + stats["fin_timeouts"])
        self.assertEqual((rows[-1]["ev"], rows[-1]["flags"], int(rows[-1]["ack"])),
                         ("RECV", "0x3", count % modulus))
        if protocol == "sr":
            self.assertEqual(stats["retries"], stats["timeouts"])
        stats["data_s"] = (data_ack_ms - int(rows[0]["t_ms"])) / 1000
        return stats, timeout_example

    def receiver_trace(self, rows, protocol, modulus, window, capacity, count):
        expected = 0
        buffered = set()
        prev_dups = out_of_order = fin_replies = 0
        example = None
        network = [(i, r) for i, r in enumerate(rows) if r["ev"] != "DELIVER"]
        cursor = 0
        while cursor < len(network):
            line, arrival = network[cursor]
            cursor += 1
            if arrival["ev"] == "CORRUPT":
                continue
            self.assertEqual(arrival["ev"], "RECV")
            wire = int(arrival["seq"])
            reply = None
            drop = None
            if arrival["flags"] == "0x2":
                self.assertEqual((expected, wire), (count, count % modulus))
                fin_replies += 1
                reply = wire
            elif fin_replies:
                drop = "window"
            else:
                width = window if protocol == "sr" else 1
                current = next((j for j in range(expected, expected + width) if j % modulus == wire), None)
                previous = next((j for j in range(max(expected - window, 0), expected) if j % modulus == wire), None)
                if current is not None and current in buffered:
                    drop, reply = "dup", wire
                elif current is not None and current < int(arrival["base"]) + capacity:
                    if current > expected:
                        out_of_order += 1
                        if example is None:
                            example = line
                    buffered.add(current)
                    reply = wire
                    while expected in buffered:
                        buffered.remove(expected)
                        expected += 1
                elif protocol == "sr" and previous is not None:
                    drop, reply = "dup", wire
                    prev_dups += 1
                else:
                    drop = "window"
                    if expected and (protocol == "gbn" or current is not None):
                        reply = (expected - 1) % modulus
            if drop is not None:
                _, r = network[cursor]
                cursor += 1
                self.assertEqual((r["ev"], int(r["seq"]), r["reason"]), ("DROP", wire, drop))
            if reply is not None:
                _, r = network[cursor]
                cursor += 1
                self.assertEqual((r["ev"], r["flags"], int(r["ack"])),
                                 ("SEND", "0x3" if arrival["flags"] == "0x2" else "0x1", reply))
                self.assertEqual(int(r["win"]), capacity - (int(r["next"]) - int(r["base"])))
        self.assertEqual(expected, count)
        self.assertGreater(fin_replies, 0)
        return out_of_order, prev_dups, example

    def transfer(self, protocol, profile, *, size=20000, bits=16, window=4, capacity=8, slow=0,
                 check_fin_drain=False):
        count = (size + 99) // 100
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            start = time.monotonic()
            payload = run_transfer(folder, profile, size, 100, window=window, protocol=protocol,
                                   seq_bits=bits, rcv_buf=capacity, slow_ms=slow, sender_timeout=240)
            wall = time.monotonic() - start
            self.assertEqual((folder / "output").read_bytes(), payload)
            tx, rx = (trace_rows(folder / name) for name in ("send.log", "recv.log"))
            for r in tx + rx:
                self.assertEqual(r["seed"], "35")
                if r.get("flags"):
                    wire = int(r["ack"] if int(r["flags"], 16) & 1 else r["seq"])
                    self.assertTrue(0 <= wire < 2**bits)
            deliveries = [(int(r["seq"]), int(r["len"])) for r in rx if r["ev"] == "DELIVER"]
            self.assertEqual(deliveries, [(j, min(100, size - 100*j)) for j in range(count)])
            stats, timeout = self.sender_trace(tx, protocol, 2**bits, window, count)
            reordered, duplicates, example = self.receiver_trace(rx, protocol, 2**bits, window, capacity, count)
            data_sends = sum(r["ev"] == "SEND" and r["flags"] == "0x0" for r in tx)
            self.assertEqual(data_sends, count + stats["retries"])
            print(f"PASS {protocol} {profile} bits={bits} W={window} bytes={size} "
                  f"data={stats['data_s']:.3f}s wall={wall:.3f}s originals={count} "
                  f"retries={stats['retries']} data_SEND={data_sends} FIN={stats['fin']} "
                  f"data_TIMEOUT={stats['timeouts']} FIN_TIMEOUT={stats['fin_timeouts']} "
                  f"DELIVER={len(deliveries)} buffered_ahead={reordered} previous_dups={duplicates} "
                  f"persist_probes={stats['probes']} "
                  "identical exit=0/0", flush=True)
            if protocol == "sr" and profile == "loss" and size == 20000:
                self.assertGreater(reordered, 0)
                self.assertIsNotNone(timeout)
                if bits == 3:
                    self.assertGreater(duplicates, 0)
                else:
                    lines = (folder / "send.log").read_text().splitlines()
                    print(*lines[timeout:timeout+2], sep="\n")
                    lines = (folder / "recv.log").read_text().splitlines()
                    reply = next(i for i in range(example+1, len(rx)) if rx[i]["ev"] == "SEND")
                    print(lines[example], lines[reply], sep="\n")
            if profile == "dup":
                self.assertGreater(duplicates, 0)
                self.assertIn("DUP", (folder / "channel.log").read_text())
            if check_fin_drain:
                fin_at = next(i for i, r in enumerate(rx) if r.get("flags") == "0x2")
                self.assertEqual(rx[fin_at]["win"], "0")
                self.assertTrue(any(r["ev"] == "DELIVER" for r in rx[fin_at+1:]))
            elif slow:
                self.assertGreater(stats["probes"], 0)
                self.assertTrue(any(r["ev"] == "RECV" and r.get("win") == "1" for r in tx))
            if size == 100000:
                result = subprocess.run(["cmp", "input", "output"], cwd=folder, check=True)
                print(f"cmp input output: exit={result.returncode}")
                channel = (folder / "channel.log").read_text()
                for direction in ("d seq", "a ack"):
                    for impairment in ("DROP policy", "CORRUPT", "DUP"):
                        self.assertRegex(channel, rf"(?m)^{direction} .*{impairment}")
                self.assertGreater(reordered, 0)
                self.assertTrue(all(any(r["ev"] == "CORRUPT" for r in rows) for rows in (tx, rx)))
                lines = (folder / "recv.log").read_text().splitlines()
                wrap = next(i for i, r in enumerate(rx) if r["ev"] == "DELIVER" and r["seq"] == "16")
                wire_zero = next(i for i, r in enumerate(rx[:wrap]) if r["ev"] == "RECV"
                                 and r.get("seq") == "0" and int(r["next"]) >= 13)
                print("Receiver at wrap:", lines[wire_zero], lines[wrap], "Receiver tail:", *lines[-6:], sep="\n")

    def test_protocol_comparisons(self):
        for profile in ("clean", "loss", "hostile"):
            for protocol in ("gbn", "sr"):
                with self.subTest(profile=profile, protocol=protocol):
                    self.transfer(protocol, profile)

    def test_three_bit_transfers(self):
        for protocol in ("gbn", "sr"):
            with self.subTest(protocol=protocol):
                self.transfer(protocol, "loss", bits=3)
        self.transfer("gbn", "clean", size=2100, bits=3, window=5)

    def test_hardest_hostile_transfer(self):
        self.transfer("sr", "hostile", size=100000, bits=4)

    def test_duplicates_and_slow_receiver(self):
        self.transfer("sr", "dup", size=2000)
        self.transfer("sr", "loss", size=1500, capacity=1, slow=200)
        self.transfer("sr", "clean", size=200, capacity=1, slow=200, check_fin_drain=True)

    def test_sr_peer_failure(self):
        case = test_task4.PeerFailure()
        self.addCleanup(case.doCleanups)
        case.run_failure(True, protocol="sr")


if __name__ == "__main__":
    unittest.main(verbosity=2)
