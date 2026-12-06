"""Run from Rdt with python3.11 tests/test_task4.py."""
from pathlib import Path
import io
import re
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from test_task1 import ROOT, config, run_transfer, running, segment, trace_rows, wait_for_log
from rdtReceiver import Receiver
from rdtSender import Sender
from segment import RDTSegment


class Handshakes(unittest.TestCase):
    def transfer(self, profile, size, *, capacity=8, slow=0, loss=None, report=False):
        count = (size + 99) // 100
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            start = time.monotonic()
            payload = run_transfer(folder, profile, size, 100, window=4, rcv_buf=capacity,
                                   slow_ms=slow, sender_timeout=90)
            wall = time.monotonic() - start
            self.assertEqual((folder / "output").read_bytes(), payload)
            tx = trace_rows(folder / "send.log")
            rx = trace_rows(folder / "recv.log")
            delivered = [(int(r["seq"]), int(r["len"])) for r in rx if r["ev"] == "DELIVER"]
            self.assertEqual(delivered, [(i, min(100, size - 100*i)) for i in range(count)])
            self.assertTrue(all(r["seed"] == "35" for r in tx + rx))

            fins = [i for i, r in enumerate(tx) if r["ev"] == "SEND" and r["flags"] == "0x2"]
            self.assertTrue(fins)
            if count:
                last_data_ack = next(i for i, r in enumerate(tx) if r["ev"] == "RECV"
                                     and r["flags"] == "0x1" and int(r["ack"]) == count - 1)
                self.assertLess(last_data_ack, fins[0])
            retries = [r for r in tx if r["ev"] == "TIMEOUT" and int(r["seq"]) == count]
            self.assertEqual(len(retries), len(fins) - 1)
            for attempt, i in enumerate(fins):
                r = tx[i]
                self.assertEqual((int(r["seq"]), int(r["base"]), int(r["next"]), r["len"]),
                                 (count, count, count, "0"))
                if attempt:
                    self.assertEqual(tx[i - 1], retries[attempt - 1])
                    self.assertGreaterEqual(int(r["t_ms"]) - int(tx[fins[attempt-1]]["t_ms"]),
                                            1000 * config.RTO_INIT - 1)
            self.assertEqual((tx[-1]["ev"], tx[-1]["flags"], int(tx[-1]["ack"]),
                              tx[-1]["len"], int(tx[-1]["base"]), int(tx[-1]["next"])),
                             ("RECV", "0x3", count, "0", count, count))

            controls = [r for r in rx if r.get("flags") in ("0x2", "0x3")]
            self.assertGreaterEqual(len(controls), 2)
            self.assertEqual(len(controls) % 2, 0)
            for fin, reply in zip(controls[::2], controls[1::2]):
                self.assertEqual((fin["ev"], fin["flags"], int(fin["seq"]), fin["len"]),
                                 ("RECV", "0x2", count, "0"))
                self.assertEqual((reply["ev"], reply["flags"], int(reply["ack"]), reply["len"]),
                                 ("SEND", "0x3", count, "0"))
                self.assertEqual(int(reply["win"]), capacity - (int(reply["next"]) - int(reply["base"])))

            channel = (folder / "channel.log").read_text()
            self.assertEqual(len(fins), len(re.findall(rf"^d seq {count} attempt ", channel, re.M)))
            self.assertEqual(len(controls)//2, len(re.findall(rf"^a ack {count} attempt ", channel, re.M)))
            if loss:
                drop = f"{loss} {('seq' if loss == 'd' else 'ack')} {count} attempt 0   DROP policy"
                self.assertIn(drop, channel)
                self.assertGreater(len(fins), 1)
                if loss == "a":
                    self.assertGreaterEqual(len(controls), 4)
                print(drop)
            if slow:
                self.assertEqual(tx[fins[0]]["win"], "0")
                self.assertEqual(controls[0]["win"], "0")
                fin_at = rx.index(controls[0])
                self.assertTrue(any(r["ev"] == "DELIVER" for r in rx[fin_at + 1:]))
            if report:
                sends = sum(r["ev"] == "SEND" and r["flags"] == "0x0" for r in tx)
                print(f"{profile} bytes={size} DELIVER={count} data_SEND={sends} FIN_SEND={len(fins)} "
                      f"sender_handshake_complete={tx[-1]['t_ms']}ms wall={wall:.3f}s")
                for name, rows in [("send.log", tx), ("recv.log", rx)]:
                    print(name)
                    for line, r in zip((folder / name).read_text().splitlines(), rows):
                        if r.get("flags") in ("0x2","0x3") or (r["ev"] == "TIMEOUT" and int(r["seq"]) == count):
                            print(line)
            if not size:
                # The complete clean empty-file exchange, including linger, precedes either fallback.
                self.assertLess(wall, 2.0)

    def test_primary_hostile(self):
        self.transfer("hostile", 20000, report=True)

    def test_first_fin_lost(self):
        self.transfer("loss", 1300, loss="d", report=True)

    def test_first_final_ack_lost(self):
        self.transfer("loss", 500, loss="a", report=True)

    def test_empty_and_partial(self):
        self.transfer("clean", 0)
        self.transfer("clean", 2050)

    def test_fin_with_full_buffer(self):
        self.transfer("clean", 200, capacity=1, slow=200)

    def test_ten_consecutive_per_profile(self):
        for profile in ("clean", "loss", "corrupt", "dup", "reorder", "hostile"):
            for run in range(1, 11):
                with self.subTest(profile=profile, run=run):
                    self.transfer(profile, 2000)
            print(f"Completed 10 runs on {profile}", flush=True)


class ControlState(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(segment, "_traceOut", io.StringIO()))
        self.enterContext(patch.object(segment, "_traceStart", None))

    def test_failure_between_admission_and_send(self):
        sock = Mock()
        sender = Sender(sock, ("127.0.0.1", 0), "gbn")
        put = sender.buf.putNext

        def admit_then_fail(seg, timeout):
            placed = put(seg, timeout)
            with sender.lock:
                sender._fail(str(OSError()))
            return placed

        with patch.object(sender.buf, "putNext", side_effect=admit_then_fail):
            self.assertFalse(sender.send(b"pending"))
        self.assertFalse(sender.close())
        sock.sendto.assert_not_called()

    def test_only_matching_fin_ack_completes_close(self):
        sock = Mock()
        sender = Sender(sock, ("127.0.0.1", 0), "gbn")
        final_ack = RDTSegment(flags=3, ackNum=0, rcvWin=8)
        with sender.lock:
            sender._processAck(final_ack)
        self.assertFalse(sender.finished.is_set())
        transmitted = threading.Event()
        sock.sendto.side_effect = lambda *_: transmitted.set()
        result = []
        worker = threading.Thread(target=lambda: result.append(sender.close()), daemon=True)
        worker.start()
        self.assertTrue(transmitted.wait(1))
        try:
            with sender.lock:
                wire = sock.sendto.call_args.args[0]
                self.assertIsNone(RDTSegment.validate(wire))
                fin = RDTSegment.unpack(wire)
                self.assertEqual((fin.flags, fin.seqNum, fin.ackNum, fin.rcvWin, fin.payload),
                                 (2, 0, 0, 0, b""))
                self.assertEqual(sender.nextSent, 1)
                deadline = sender.deadline
                for unrelated in (RDTSegment(flags=1), RDTSegment(flags=3, ackNum=1),
                                  RDTSegment(flags=3, payload=b"extra")):
                    sender._processAck(unrelated)
                    self.assertFalse(sender.finished.is_set())
                    self.assertEqual(sender.deadline, deadline)
        finally:
            with sender.lock:
                sender._processAck(final_ack)
            worker.join(1)
        self.assertEqual(result, [True])

    def test_receiver_linger_rejects_new_data(self):
        sock = Mock()
        addr = ("127.0.0.1", 0)
        receiver = Receiver(sock, addr, "gbn")
        clock = self.enterContext(patch("rdtReceiver.time.monotonic", return_value=1.0))
        fin = RDTSegment(seqNum=1, flags=2)
        inputs = iter([fin, RDTSegment(payload=b"first"), fin,
                       RDTSegment(seqNum=1, payload=b"late"), fin])

        def receive(_):
            seg = next(inputs, None)
            if seg is None:
                clock.return_value += receiver.linger + 0.1
                raise socket.timeout
            return seg.pack(), addr

        sock.recvfrom.side_effect = receive
        receiver._networkLoop()
        replies = [RDTSegment.unpack(c.args[0]) for c in sock.sendto.call_args_list]
        self.assertEqual([(r.flags, r.ackNum) for r in replies], [(1, 0), (3, 1), (3, 1)])
        self.assertTrue(all((r.seqNum, r.payload, r.rcvWin) == (0, b"", config.RCV_BUF-1)
                            for r in replies))
        self.assertEqual(receiver.receive(), b"first")
        self.assertIsNone(receiver.receive())
        self.assertTrue(receiver.waitClosed())


class PeerFailure(unittest.TestCase):
    def run_failure(self, kill_receiver, protocol="gbn"):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "input").write_bytes(b"x" * (100000 if kill_receiver else 0))
            with running(folder, str(ROOT / "channel.py"), ["--ports", "0,0", "--profile", "clean"],
                         "channel.log") as channel:
                log = folder / "channel.log"
                ports = wait_for_log(log, r"port (\d+) side sender\nListening on port (\d+) side receiver", channel)
                if kill_receiver:
                    receiver = self.enterContext(running(folder, str(ROOT / "rdtReceiver.py"),
                        ["--channel", ports[2], "--out", "output", "--trace", "recv.log",
                         "--protocol", protocol], "receiver.console"))
                    wait_for_log(log, "receiver registered", receiver)
                with running(folder, str(ROOT / "rdtSender.py"), ["--channel", ports[1],
                             "--in", "input", "--trace", "send.log", "--protocol", protocol], "sender.console") as sender:
                    if kill_receiver:
                        wait_for_log(log, "a ack 0 attempt", sender)
                        self.assertLess((folder / "output").stat().st_size, 100000)
                        self.assertIsNone(sender.poll())
                        self.assertNotIn("flags=0x2", (folder / "send.log").read_text())
                        receiver.kill()
                        receiver.wait(timeout=2)
                    start = time.monotonic()
                    # Allow for a last in-flight ACK, process startup, and scheduling.
                    bound = 20 * config.RTO_INIT + config.PERSIST + 1
                    status = sender.wait(timeout=bound)
                    elapsed = time.monotonic() - start
                    self.assertNotEqual(status, 0)
                    self.assertLess(elapsed, bound)
                    self.assertIn("transfer failed:", (folder / "sender.console").read_text())
                    trace = trace_rows(folder / "send.log")
                    self.assertGreater(sum(r["ev"] == "TIMEOUT" for r in trace), 1)
                    fins = [r for r in trace if r.get("flags") == "0x2"]
                    if kill_receiver:
                        self.assertFalse(fins)
                    else:
                        self.assertGreater(len(fins), 1)
                    print(f"Peer failure ({'data' if kill_receiver else 'FIN'}): exit={status} "
                          f"elapsed={elapsed:.3f}s watchdog={bound:.2f}s", flush=True)

    def test_receiver_killed_mid_transfer(self):
        self.run_failure(True)

    def test_unreachable_during_fin(self):
        self.run_failure(False)


if __name__ == "__main__":
    unittest.main(verbosity=2)
