"""Run from Rdt with python3.11 tests/test_task2.py."""
from collections import Counter
from pathlib import Path
import io
import re
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from test_task1 import config, data_events, run_transfer, segment, trace_rows
from rdtReceiver import Receiver
from rdtSender import Sender
from segment import RDTSegment


class ProtocolEvents(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(segment, "_traceOut", io.StringIO()))
        self.enterContext(patch.object(segment, "_traceStart", None))

    def test_single_timer_and_transmitted_boundary(self):
        sock = Mock()
        clock = self.enterContext(patch("rdtSender.time.monotonic", return_value=10.0))
        self.enterContext(patch.object(config, "WINDOW", 4))
        sender = Sender(sock, ("127.0.0.1", 0), "gbn")

        def ack(number):
            with sender.lock:
                sender._processAck(RDTSegment(flags=segment.FLAG_ACK, ackNum=number, rcvWin=4))

        self.assertTrue(sender.send(b"a"))
        first_deadline = sender.deadline
        self.assertEqual(first_deadline, 10.0 + config.RTO_INIT)
        for payload in (b"b", b"c"):
            clock.return_value += 0.01
            self.assertTrue(sender.send(payload))
            self.assertEqual(sender.deadline, first_deadline)

        # Pause at the same state as send() immediately after putNext() for index 3.
        self.assertTrue(sender.buf.putNext(RDTSegment(seqNum=3, payload=b"d"), timeout=0))
        ack(3)
        self.assertEqual((sender.buf.base, sender.deadline), (0, first_deadline))
        ack(1)
        self.assertEqual(sender.buf.base, 2)
        self.assertIsNone(sender.buf.get(0))
        self.assertIsNone(sender.buf.get(1))
        restarted = sender.deadline
        self.assertEqual(restarted, clock.return_value + config.RTO_INIT)
        clock.return_value += 0.01
        ack(1)
        self.assertEqual((sender.buf.base, sender.deadline), (2, restarted))

        clock.return_value = restarted
        with sender.lock:
            sender._checkTimeout()
        sent = [RDTSegment.unpack(call.args[0]).seqNum for call in sock.sendto.call_args_list]
        self.assertEqual(sent, [0, 1, 2, 2])
        self.assertEqual(sender.deadline, restarted + config.RTO_INIT)
        ack(2)
        self.assertEqual((sender.buf.base, sender.deadline), (3, None))
        self.assertIsNotNone(sender.buf.get(3))
        clock.return_value += 10
        with sender.lock:
            sender._checkTimeout()
        self.assertEqual(sock.sendto.call_count, 4)

    def test_gap_before_first_data(self):
        sock = Mock()
        addr = ("127.0.0.1", 0)
        sock.recvfrom.side_effect = [(RDTSegment(seqNum=1, payload=b"b").pack(), addr),
                                     OSError("socket closed")]
        sock.fileno.return_value = -1
        receiver = Receiver(sock, addr, "gbn")
        receiver._networkLoop()
        sock.sendto.assert_not_called()
        self.assertEqual(receiver.buf.outstanding(), 0)
        self.assertIn("seq=1 reason=window", segment._traceOut.getvalue())


class GbnTransfers(unittest.TestCase):
    def check_sender(self, rows, window, count):
        # Reconstruct the outstanding range from original sends and advancing ACKs.
        base = end = peak = 0
        effective = window
        room_since_send = True  # One producer can reserve a slot before an ACK shrinks the limit.
        jumps = []
        bursts = []
        i = 0
        while i < len(rows):
            row = rows[i]
            ev = row["ev"]
            if ev == "SEND":
                self.assertEqual((int(row["seq"]), row["flags"]), (end, "0x0"))
                self.assertTrue(room_since_send or (effective == 0 and end == base))
                end += 1
                self.assertEqual((int(row["base"]), int(row["next"]), int(row["win"])),
                                 (base, end, effective))
                self.assertLessEqual(end - base, window)
                room_since_send = end - base < effective
                peak = max(peak, end - base)
            elif ev == "RECV":
                self.assertEqual((int(row["base"]), int(row["next"]), row["flags"]),
                                 (base, end, "0x1"))
                ack = int(row["ack"])
                if max(0, base - 1) <= ack < end:
                    effective = int(row["win"])
                self.assertEqual(int(row["win"]), effective)
                self.assertTrue(0 <= effective <= window)
                if base <= ack < end:
                    if ack > base:
                        jumps.append((i, base, ack))
                    base = ack + 1
                    if base == count:
                        final_ack_ms = int(row["t_ms"])
                room_since_send |= end - base < effective
            elif ev == "TIMEOUT":
                self.assertLess(base, end)
                self.assertEqual((int(row["seq"]), int(row["base"]), int(row["next"])),
                                 (base, base, end))
                bursts.append((i, end - base))
                for seq in range(base, end):
                    i += 1
                    retry = rows[i]
                    self.assertEqual((retry["ev"], int(retry["seq"]), int(retry["base"]),
                                      int(retry["next"]), int(retry["win"]), retry["flags"]),
                                     ("SEND", seq, base, end, effective, "0x0"))
            else:
                self.assertEqual((ev, row["reason"]), ("DROP", "window"))
            i += 1
        self.assertEqual((base, end), (count, count))
        self.assertEqual(peak, window)
        elapsed = (final_ack_ms - int(rows[0]["t_ms"])) / 1000
        return jumps, bursts, elapsed

    def check_receiver(self, rows, count):
        expected = 0
        gaps = []
        network = [r for r in rows if r["ev"] != "DELIVER"]
        i = 0
        while i < len(network):
            arrival = network[i]
            self.assertEqual((arrival["ev"], arrival["flags"]), ("RECV", "0x0"))
            seq = int(arrival["seq"])
            i += 1
            if seq == expected and int(arrival["win"]) > 0:
                expected += 1
            else:
                self.assertEqual((network[i]["ev"], int(network[i]["seq"]), network[i]["reason"]),
                                 ("DROP", seq, "window"))
                if seq > expected and expected > 0:
                    gaps.append((seq, expected - 1))
                i += 1
            if expected:
                self.assertEqual((network[i]["ev"], network[i]["flags"], int(network[i]["ack"])),
                                 ("SEND", "0x1", expected - 1))
                i += 1
        self.assertEqual(expected, count)
        return gaps

    def transfer(self, profile, window):
        size, mss = 20000, 100
        count = size // mss
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            start = time.monotonic()
            payload = run_transfer(folder, profile, size, mss, window=window, sender_timeout=80)
            wall = time.monotonic() - start
            self.assertEqual((folder / "output").read_bytes(), payload)
            sender = data_events(trace_rows(folder / "send.log"), count)
            receiver = data_events(trace_rows(folder / "recv.log"), count)
            channel = (folder / "channel.log").read_text()
            self.assertTrue(all(int(r["seed"]) == 35 for r in sender + receiver))
            deliveries = [(int(r["seq"]), int(r["len"])) for r in receiver if r["ev"] == "DELIVER"]
            self.assertEqual(deliveries, [(i, mss) for i in range(count)])
            jumps, bursts, elapsed = self.check_sender(sender, window, count)
            gaps = self.check_receiver(receiver, count)
            counts = Counter(r["ev"] for r in sender)
            data_attempts = [n for n in re.findall(r"^d seq (\d+) attempt ", channel, re.M)
                             if int(n) != count]
            self.assertEqual(counts["SEND"], len(data_attempts))
            print(f"PASS {profile} W={window} bytes={size} data={elapsed:.3f}s "
                  f"wall={wall:.3f}s SEND={counts['SEND']} TIMEOUT={len(bursts)} "
                  f"DELIVER={len(deliveries)}", flush=True)

            if profile == "loss" and window == 4:
                lines = (folder / "send.log").read_text().splitlines()
                full = [i for i, length in bursts if length == window]
                self.assertTrue(full, "expected at least one full-window retransmission")
                print(*lines[full[0]:full[0] + window + 1], sep="\n")
                lost_acks = {int(n) for n in re.findall(r"^a ack (\d+) attempt 0 +DROP policy", channel, re.M)}
                for i, base, ack in jumps:
                    skipped = lost_acks.intersection(range(base, ack))
                    if skipped:
                        lost = min(skipped)
                        print(re.search(rf"^a ack {lost} attempt 0 +DROP policy", channel, re.M)[0])
                        print(*lines[i:i + 2], sep="\n")
                        break
                else:
                    self.fail("no cumulative ACK covered a lost earlier ACK")
            if profile == "reorder":
                self.assertTrue(gaps, "expected a future segment followed by a repeated ACK")
                seq, ack = gaps[0]
                lines = [s for s in (folder / "recv.log").read_text().splitlines() if "ev=DELIVER" not in s]
                for i, line in enumerate(lines):
                    if f"ev=DROP    seq={seq} reason=window" in line and f" ack={ack} " in lines[i + 1]:
                        print(*lines[i - 1:i + 2], sep="\n")
                        break

    def test_loss_window_four(self):
        self.transfer("loss", 4)

    def test_loss_window_one(self):
        self.transfer("loss", 1)

    def test_clean_window_four(self):
        self.transfer("clean", 4)

    def test_clean_window_eight(self):
        self.transfer("clean", 8)

    def test_reorder_window_four(self):
        self.transfer("reorder", 4)


if __name__ == "__main__":
    unittest.main(verbosity=2)
