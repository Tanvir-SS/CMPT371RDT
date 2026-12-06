"""Run from Rdt with python3.11 tests/test_task1.py."""
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import config
import segment
from segment import RDTSegment, RdtBuffer


class SegmentAndBuffer(unittest.TestCase):
    def test_reference_and_checksum(self):
        original = RDTSegment(seqNum=7, length=3, payload=b"abc")
        wire = original.pack()
        self.assertEqual(segment.HEADER_LEN, 16)
        self.assertEqual(len(wire), 19)
        self.assertEqual(wire[:16].hex(), "000000070000000000003b9300000003")
        self.assertEqual(struct.unpack_from(segment.HEADER, wire), (7, 0, 0, 15251, 0, 3))
        self.assertEqual(segment.checksum(b"abc"), 0x3B9D)
        self.assertEqual(segment.checksum(bytes.fromhex("ffff ffff 0001")), 0xFFFE)
        self.assertEqual(segment.checksum(wire), 0)
        self.assertEqual(RDTSegment.unpack(wire).payload, b"abc")
        self.assertEqual(RDTSegment.unpack(wire).pack(), wire)

    def test_validation_and_flags(self):
        for flags in range(4):
            seg = RDTSegment(seqNum=7, ackNum=9, flags=flags, payload=b"abc")
            self.assertIsNone(RDTSegment.validate(seg.pack()))
            self.assertEqual(seg.isAck, flags in (1, 3))
            self.assertEqual(seg.isFin, flags in (2, 3))
        for seg, reason in [(RDTSegment(flags=4), "flags"), (RDTSegment(length=1), "length")]:
            wire = seg.pack()
            self.assertEqual(RDTSegment.validate(wire), reason)
            self.assertEqual(RDTSegment.validate(wire + b"x"), "checksum")
        self.assertEqual(RDTSegment.validate(b"\xff\xff"), "length")
        self.assertEqual(RDTSegment.validate(b"x"), "checksum")

    def test_invalid_datagram_traces(self):
        with patch.object(segment, "traceDrop") as drop, patch.object(segment, "traceCorrupt") as corrupt:
            self.assertIsNone(segment.decodeReceived(RDTSegment(seqNum=6, flags=4).pack()))
            drop.assert_called_once_with(6, "flags")
            self.assertIsNone(segment.decodeReceived(RDTSegment(ackNum=3, flags=1, length=1).pack()))
            drop.assert_called_with(3, "length")
            self.assertIsNone(segment.decodeReceived(b"x"))
            corrupt.assert_called_once_with(-1)

    def test_buffer_in_order(self):
        buf = RdtBuffer(4)
        items = [RDTSegment(seqNum=i) for i in range(3)]
        self.assertEqual((buf.freeSlots(), buf.outstanding()), (4, 0))
        for seg in items:
            self.assertTrue(buf.putNext(seg))
        self.assertEqual((buf.freeSlots(), buf.outstanding(), buf.firstEmpty()), (1, 3, 3))
        self.assertIs(buf.get(1), items[1])
        self.assertEqual([buf.getNext(0) for _ in items], items)
        self.assertEqual((buf.freeSlots(), buf.outstanding()), (4, 0))

    def test_wait_close_and_drain(self):
        buf = RdtBuffer(1)
        seg = RDTSegment()
        producer = threading.Timer(0.3, buf.putNext, args=(seg,))
        start = time.monotonic()
        producer.start()
        try:
            self.assertIs(buf.getNext(2), seg)
            self.assertGreaterEqual(time.monotonic() - start, 0.29)
        finally:
            producer.join(2)
        self.assertIsNone(buf.getNext(0.02))
        self.assertTrue(buf.putNext(seg))
        buf.close()
        self.assertIs(buf.getNext(0), seg)
        self.assertIsNone(buf.getNext(0))

        empty = RdtBuffer(1)
        closer = threading.Timer(0.05, empty.close)
        closer.start()
        try:
            start = time.monotonic()
            self.assertIsNone(empty.getNext(2))
            self.assertLess(time.monotonic() - start, 1.5)
        finally:
            closer.join(2)

    def test_indexed_insert_and_ack(self):
        buf = RdtBuffer(2)
        first, second = RDTSegment(), RDTSegment(seqNum=1)
        self.assertFalse(buf.putSeqNum(second, 2))
        self.assertTrue(buf.putSeqNum(second, 1))
        self.assertFalse(buf.putSeqNum(second, 1))
        self.assertIsNone(buf.getNext(0.01))  # A later slot cannot fill the gap.
        self.assertFalse(buf.markAcked(0))
        self.assertTrue(buf.putSeqNum(first, 0))
        self.assertTrue(buf.markAcked(1))
        self.assertEqual(buf.outstanding(), 2)
        self.assertTrue(buf.markAcked(0))
        self.assertEqual((buf.base, buf.freeSlots()), (2, 2))
        self.assertFalse(buf.markAcked(1))
        self.assertFalse(buf.putSeqNum(first, 0))
        self.assertTrue(buf.putSeqNum(first, 2))  # Physical slot zero is reusable.
        self.assertIs(buf.getNext(0), first)


@contextmanager
def running(folder, program, args, log):
    with (folder / log).open("w") as output:
        proc = subprocess.Popen([sys.executable, program, *args], cwd=folder,
                                stdout=output, stderr=subprocess.STDOUT)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=3)


def wait_for_log(path, pattern, proc):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        contents = path.read_text()
        match = re.search(pattern, contents)
        if match:
            return match
        if proc.poll() is not None:
            break
        time.sleep(0.01)
    raise AssertionError(f"Missing {pattern!r} in {path.name}: {path.read_text()}")


def run_transfer(folder, profile, size, mss, *, window=1, sender_timeout=30,
                 rcv_buf=None, slow_ms=0, protocol="gbn", seq_bits=None):
    for name in ("channel.py", "rdtSender.py", "rdtReceiver.py", "segment.py"):
        shutil.copyfile(ROOT / name, folder / name)
    settings = (ROOT / "config.py").read_text()
    overrides = {"WINDOW": window, "MSS": mss}
    if rcv_buf is not None:
        overrides["RCV_BUF"] = rcv_buf
    if seq_bits is not None:
        overrides["SEQ_BITS"] = seq_bits
    for key, value in overrides.items():
        settings, count = re.subn(rf"^{key} = \d+", f"{key} = {value}", settings,
                                  flags=re.MULTILINE)
        if count != 1:
            raise AssertionError(f"Could not configure {key} in temporary copy")
    (folder / "config.py").write_text(settings)
    payload = bytes(i % 251 for i in range(size))
    (folder / "input").write_bytes(payload)
    channel_log = folder / "channel.log"
    with running(folder, "channel.py", ["--ports", "0,0", "--profile", profile],
                 "channel.log") as channel:
        ports = wait_for_log(channel_log, r"port (\d+) side sender\nListening on port (\d+) side receiver", channel)
        receiver_args = ["--channel", ports[2], "--out", "output", "--trace", "recv.log", "--protocol", protocol]
        if slow_ms:
            receiver_args.extend(["--slow", str(slow_ms)])
        sender_args = ["--channel", ports[1], "--in", "input", "--trace", "send.log", "--protocol", protocol]
        with running(folder, "rdtReceiver.py", receiver_args, "receiver.console") as receiver:
            wait_for_log(channel_log, "receiver registered", receiver)
            with running(folder, "rdtSender.py", sender_args, "sender.console") as sender:
                for proc, log, timeout in [(sender, "sender.console", sender_timeout),
                                           (receiver, "receiver.console", 10)]:
                    status = proc.wait(timeout=timeout)
                    console = (folder / log).read_text()
                    if status != 0 or "Traceback" in console:
                        raise AssertionError(f"{log} (exit {status}): {console}")
    return payload


def trace_rows(path):
    return [dict(field.split("=", 1) for field in line.split())
            for line in path.read_text().splitlines()]


def data_events(rows, fin_index):
    # Keep every application delivery, including data drained after FIN.
    return [r for r in rows if r.get("flags") not in ("0x2", "0x3")
            and not (r["ev"] == "TIMEOUT" and int(r["base"]) == int(r["next"]) == fin_index)]


class Transfers(unittest.TestCase):
    def check_sender(self, sender, count):
        # Advance our independent one-slot model only on an observed, matching ACK.
        base = 0
        sends = Counter()
        timeouts = Counter()
        last_send_ms = None
        for i, row in enumerate(sender):
            event = row["ev"]
            if event == "SEND":
                seq = int(row["seq"])
                self.assertEqual((seq, int(row["base"]), int(row["next"]), int(row["win"])),
                                 (base, base, base + 1, 1))
                self.assertEqual(row["flags"], "0x0")
                if sends[seq]:
                    self.assertEqual(sender[i - 1]["ev"], "TIMEOUT")
                sends[seq] += 1
                last_send_ms = int(row["t_ms"])
            elif event == "TIMEOUT":
                self.assertIsNotNone(last_send_ms)
                self.assertGreaterEqual(int(row["t_ms"]) - last_send_ms,
                                        int(config.RTO_INIT * 1000) - 1)
                self.assertEqual(int(row["seq"]), base)
                self.assertEqual((sender[i + 1]["ev"], int(sender[i + 1]["seq"])), ("SEND", base))
                timeouts[base] += 1
            elif event == "RECV" and row["flags"] == "0x1" and int(row["ack"]) == base:
                self.assertGreater(sends[base], 0)
                base += 1
        self.assertEqual(base, count)
        self.assertEqual(sends.total(), count + timeouts.total())

        return sends, timeouts

    def check_duplicate_acks(self, receiver):
        # Each duplicate prompts another ACK of the last accepted in-order data.
        network = [r for r in receiver if r["ev"] != "DELIVER"]
        duplicates = Counter()
        last_ack = None
        for i, row in enumerate(network):
            if row["ev"] == "SEND":
                self.assertEqual((row["flags"], row["len"]), ("0x1", "0"))
                self.assertEqual(int(row["win"]), config.RCV_BUF - (int(row["next"]) - int(row["base"])))
                last_ack = int(row["ack"])
            elif row["ev"] == "DROP":
                self.assertEqual(row["reason"], "window")
                seq = int(row["seq"])
                self.assertEqual((network[i + 1]["ev"], int(network[i + 1]["ack"])), ("SEND", last_ack))
                duplicates[seq] += 1

        return duplicates

    def check_channel(self, channel, sender, receiver, sends, timeouts, profile, fin_index):
        # Each channel decision corresponds to a real endpoint SEND, including repeats.
        decisions = re.findall(r"^([da]) (?:seq|ack) (\d+) attempt \d+ +(.*)$", channel, re.M)
        for direction, rows, flag in [("d", sender, "0x2"), ("a", receiver, "0x3")]:
            control_sends = sum(r["ev"] == "SEND" and r["flags"] == flag for r in rows)
            self.assertGreater(control_sends, 0)
            self.assertEqual(control_sends, sum(d == direction and int(n) == fin_index
                                                for d, n, _ in decisions))
        self.assertTrue(any(r["ev"] == "RECV" and r["flags"] == "0x3"
                            and int(r["ack"]) == fin_index for r in sender))
        for direction, rows in [("d", receiver), ("a", sender)]:
            corrupt = sum(1 + ("DUP" in decision) for d, _, decision in decisions
                          if d == direction and "CORRUPT" in decision)
            self.assertEqual(sum(r["ev"] == "CORRUPT" for r in rows), corrupt)
        decisions = [(d, n, plan) for d, n, plan in decisions if int(n) != fin_index]
        receiver = data_events(receiver, fin_index)
        acks = Counter(int(r["ack"]) for r in receiver if r["ev"] == "SEND")
        self.assertEqual(sends, Counter(int(n) for d, n, _ in decisions if d == "d"))
        self.assertEqual(acks, Counter(int(n) for d, n, _ in decisions if d == "a"))

        duplicates = self.check_duplicate_acks(receiver)
        faults = Counter()
        for direction, number, decision in decisions:
            seq = int(number)
            if "DROP policy" in decision or "CORRUPT" in decision:
                fault = "loss" if "DROP policy" in decision else "corrupt"
                copies = 2 if fault == "corrupt" and "DUP" in decision else 1
                faults[direction, fault] += copies
                if profile in ("loss", "corrupt"):
                    self.assertGreater(timeouts[seq], 0)
                    if direction == "a":
                        self.assertGreater(duplicates[seq], 0)
            if "DUP" in decision:
                faults[direction, "dup"] += 1
                if profile == "dup" and direction == "d":
                    self.assertGreater(duplicates[seq], 0)
        if profile in ("loss", "corrupt"):
            for direction in ("d", "a"):
                self.assertGreater(faults[direction, profile], 0)
        if profile == "dup":
            self.assertGreater(faults["d", "dup"], 0)
        return faults

    def transfer(self, profile, size=2000, mss=100):
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            payload = run_transfer(folder, profile, size, mss)
            self.assertEqual((folder / "output").read_bytes(), payload)
            sender = trace_rows(folder / "send.log")
            receiver = trace_rows(folder / "recv.log")
            channel = (folder / "channel.log").read_text()
            count = (size + mss - 1) // mss
            delivered = [(int(r["seq"]), int(r["len"])) for r in receiver if r["ev"] == "DELIVER"]
            self.assertEqual(delivered, [(i, min(mss, size - i * mss)) for i in range(count)])
            self.assertTrue(all(int(r["seed"]) == segment.SEED for r in sender + receiver))

            sends, timeouts = self.check_sender(data_events(sender, count), count)
            faults = self.check_channel(channel, sender, receiver, sends, timeouts, profile, count)
            print(f"PASS {profile} {size} bytes MSS={mss}: {sends.total()} data SEND, "
                  f"{timeouts.total()} TIMEOUT, {len(delivered)} DELIVER, "
                  f"{faults['d','corrupt']}/{faults['a','corrupt']} data/ACK corrupt",
                  flush=True)
            if profile == "loss":
                print(*(line for line in channel.splitlines() if line.startswith("a ack 5 ")), sep="\n")
                for name in ("send.log", "recv.log"):
                    print(name, *(line for line in (folder / name).read_text().splitlines()
                                  if re.search(r"\b(?:seq|ack)=5\b", line)), sep="\n")

    def test_loss(self):
        self.transfer("loss")

    def test_corruption_both_directions(self):
        self.transfer("corrupt")

    def test_duplication(self):
        self.transfer("dup")

    def test_partial_final_segment(self):
        self.transfer("clean", 2050)

    def test_empty_file(self):
        self.transfer("clean", 0)

    def test_smaller_mss(self):
        self.transfer("clean", 2050, 40)

    def test_ten_consecutive_hostile_transfers(self):
        for run in range(1, 11):
            with self.subTest(run=run):
                self.transfer("hostile")


if __name__ == "__main__":
    unittest.main(verbosity=2)
