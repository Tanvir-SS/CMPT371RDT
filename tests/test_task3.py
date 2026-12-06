"""Run from Rdt with python3.11 tests/test_task3.py."""
from collections import Counter, defaultdict
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from test_task1 import config, data_events, run_transfer, segment, trace_rows
import test_task2
from rdtSender import Sender
from segment import RDTSegment


class SenderFlowControl(unittest.TestCase):
    def setUp(self):
        self.trace = self.enterContext(patch.object(segment, "_traceOut", io.StringIO()))
        self.enterContext(patch.object(segment, "_traceStart", None))
        self.enterContext(patch.object(config, "WINDOW", 4))
        self.sock = Mock()
        self.sender = Sender(self.sock, ("127.0.0.1", 0), "gbn")

    def ack(self, number, room):
        with self.sender.lock:
            self.sender._processAck(RDTSegment(ackNum=number, flags=segment.FLAG_ACK, rcvWin=room))

    def test_duplicate_updates_and_retransmission(self):
        sender = self.sender
        for payload in (b"a", b"b", b"c"):
            self.assertTrue(sender.send(payload))
        self.ack(0, 1)
        deadline = sender.deadline
        self.ack(0, 0)
        self.assertEqual((sender.buf.limit, sender.buf.base, sender.deadline), (0, 1, deadline))
        line = next(s for s in reversed(self.trace.getvalue().splitlines()) if "ev=RECV" in s)
        self.assertIn("base=1 next=3 win=0", line)
        self.ack(3, 8)  # An impossible future ACK cannot reopen the window.
        self.assertEqual(sender.buf.limit, 0)
        with patch("rdtSender.time.monotonic", return_value=deadline), sender.lock:
            sender._checkTimeout()
        sent = [RDTSegment.unpack(c.args[0]).seqNum for c in self.sock.sendto.call_args_list]
        self.assertEqual(sent, [0, 1, 2, 1, 2])
        self.assertIsNone(sender.probeAt)
        deadline = sender.deadline
        self.ack(0, 9)
        self.assertEqual((sender.buf.limit, sender.buf.base, sender.deadline), (4, 1, deadline))

    def test_force_only_after_a_full_closed_idle_interval(self):
        sender = self.sender
        clock = self.enterContext(patch("rdtSender.time.monotonic", return_value=0.0))
        sender.send(b"a")
        self.ack(0, 1)
        sender.send(b"b")
        put = sender.buf.putNext
        waits, forced_at = [], []

        def timed_put(seg, timeout=None, force=False):
            if force:
                forced_at.append(clock.return_value)
                return put(seg, force=True)
            self.assertLess(len(waits), 4, "sender failed to probe")
            self.assertFalse(put(seg, timeout=0))
            waits.append(timeout)
            end_of_wait = clock.return_value + timeout
            # The first wait expires with a nonzero full window.
            if len(waits) == 2:
                self.ack(0, 0)  # Duplicate closes the window with b still outstanding.
            elif len(waits) == 3:
                clock.return_value += timeout / 2
                self.ack(1, 0)  # The persist interval begins only now.
            elif len(waits) == 4:
                self.assertAlmostEqual(timeout, config.PERSIST / 2)
            clock.return_value = end_of_wait
            return False

        with patch.object(sender.buf, "putNext", side_effect=timed_put):
            self.assertTrue(sender.send(b"c"))
        self.assertEqual(waits[:3], [config.PERSIST] * 3)
        self.assertEqual(forced_at, [3.5 * config.PERSIST])
        self.assertEqual(sender.buf.outstanding(), 1)
        self.assertEqual(RDTSegment.unpack(self.sock.sendto.call_args.args[0]).payload, b"c")

    def test_admission_just_before_a_shrink(self):
        sender = self.sender
        sender.send(b"a")
        put = sender.buf.putNext

        def admit_then_shrink(seg, timeout=None, force=False):
            self.assertFalse(force)
            admitted = put(seg, timeout)
            self.ack(0, 0)
            self.assertEqual((sender.buf.base, sender.buf.next, sender.nextSent), (1, 2, 1))
            return admitted

        with patch.object(sender.buf, "putNext", side_effect=admit_then_shrink):
            self.assertTrue(sender.send(b"b"))
        self.assertEqual((sender.buf.limit, sender.buf.outstanding(), sender.nextSent), (0, 1, 2))
        self.assertEqual(self.sock.sendto.call_count, 2)
        self.assertIsNotNone(sender.deadline)


class SlowTransfers(unittest.TestCase):
    def transfer(self, size, capacity):
        window, mss = 4, 100
        count = size // mss
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            payload = run_transfer(folder, "loss", size, mss, window=window, rcv_buf=capacity,
                                   slow_ms=200, sender_timeout=150)
            self.assertEqual((folder / "output").read_bytes(), payload)
            sender = data_events(trace_rows(folder / "send.log"), count)
            receiver = data_events(trace_rows(folder / "recv.log"), count)
            self.assertTrue(all(r["seed"] == "35" for r in sender + receiver))
            delivered = [(int(r["seq"]), int(r["len"])) for r in receiver if r["ev"] == "DELIVER"]
            self.assertEqual(delivered, [(n, mss) for n in range(count)])
            gbn = test_task2.GbnTransfers()
            _, bursts, seconds = gbn.check_sender(sender, window, count)
            gbn.check_receiver(receiver, count)

            advertised = defaultdict(set)
            for row in receiver:
                if row["ev"] == "SEND":
                    occupied = int(row["next"]) - int(row["base"])
                    self.assertTrue(0 <= occupied <= capacity)
                    self.assertEqual(int(row["win"]), capacity - occupied)
                    advertised[int(row["ack"])].add(min(window, int(row["win"])))
            probes, evidence = self.check_probes(sender, advertised)
            self.assertGreater(probes, 0)
            wins = {int(r["win"]) for r in sender if r["ev"] == "RECV"}
            self.assertIn(0, wins)
            self.assertIn(1, wins)
            sends = Counter(r["ev"] for r in sender)["SEND"]
            print(f"PASS loss RCV_BUF={capacity} slow=200 bytes={size} data={seconds:.3f}s "
                  f"SEND={sends} TIMEOUT={len(bursts)} probes={probes} DELIVER={count}", flush=True)
            if capacity == 8:
                self.assertIsNotNone(evidence, "expected a probe ACK reopening ordinary admission")
                closed, probe, reopened, resumed = evidence
                receiver_lines = (folder / "recv.log").read_text().splitlines()
                print("Receiver advertisement:")
                print(next(line for row, line in zip(receiver, receiver_lines)
                           if row["ev"] == "SEND" and row["ack"] == sender[closed]["ack"]
                           and row["win"] == "0"))
                lines = (folder / "send.log").read_text().splitlines()
                print("Sender closed window, probe, response and next send:")
                print(lines[closed], *lines[probe:reopened + 1], lines[resumed], sep="\n")

    def check_probes(self, rows, advertised):
        base = end = probes = 0
        win = 4
        closed_idle = probe = reopened = evidence = None
        # One ordinary slot may already be reserved when the latest ACK shrinks the window.
        could_have_reserved = True
        for i, row in enumerate(rows):
            event = row["ev"]
            if event == "RECV":
                ack = int(row["ack"])
                if max(0, base - 1) <= ack < end:
                    win = int(row["win"])
                    self.assertIn(win, advertised[ack])
                    base = max(base, ack + 1)
                if win == 0 and base == end:
                    if closed_idle is None:
                        closed_idle = i
                else:
                    closed_idle = None
                if probe is not None and ack == int(rows[probe]["seq"]) and win > 0:
                    reopened = i
                could_have_reserved |= end - base < win
            elif event == "SEND" and int(row["seq"]) == end:
                self.assertEqual(int(row["win"]), win)
                if win == 0 and closed_idle is not None:
                    delay = int(row["t_ms"]) - int(rows[closed_idle]["t_ms"])
                    if delay >= config.PERSIST * 1000 - 1:
                        self.assertEqual(end, base)
                        self.assertEqual((row["flags"], int(row["len"])), ("0x0", 100))
                        closed, probe, reopened = closed_idle, i, None
                        probes += 1
                    else:
                        self.assertTrue(could_have_reserved, "probe sent before PERSIST")
                else:
                    self.assertTrue(could_have_reserved, "ordinary admission exceeded the window")
                if reopened is not None and win > 0 and evidence is None:
                    evidence = (closed, probe, reopened, i)
                closed_idle = None
                end += 1
                could_have_reserved = end - base < win
        return probes, evidence

    def test_primary_slow_receiver(self):
        self.transfer(20000, 8)

    def test_single_slot_receiver(self):
        self.transfer(1500, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
