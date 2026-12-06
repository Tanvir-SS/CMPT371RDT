# Name: Tanvir Singh Shergill (301371285), Harshit (Harry) Gupta (301370089), Neil Doknjas (301586168)
"""The receiving half of the protocol: Go-Back-N and Selective Repeat.

Go-Back-N keeps a receive window of one and buffers nothing. Selective Repeat
buffers out-of-order segments and acknowledges each one individually, and must
acknowledge again any segment it has already delivered.

Everything below the GIVEN line is written for you, including the argument
parser, the registration datagram and the writing of the output file.
Implement the class above it.
"""

import argparse
import socket
import sys
import threading
import time

import config
import segment
from segment import RDTSegment, RdtBuffer


class Receiver:
    """One direction of a connection, from the channel into the application.

    Two threads. The network thread you start in start() owns the socket and
    decides what to do with each arriving segment; the application thread calls
    receive() and blocks until there is something in order to hand it.
    """

    def __init__(self, sock, channelAddr, protocol):
        """Set up the receive buffer.

        One segment.RdtBuffer of config.RCV_BUF slots holds everything. A
        segment enters it at the index its sequence number names and leaves it
        when the application reads that index, so in-order, exactly-once
        delivery comes out of the buffer rather than out of code you write, and
        the space left in it is what rcvWin advertises.

        Two indices matter and they are not the same:

            buf.base          the next index the APPLICATION has not read
            buf.firstEmpty()  the next index YOU have not received  (rcvBase)

        A slow application leaves segments sitting between them. Compare an
        arriving segment against firstEmpty(), never against base.

        Selective Repeat also needs the width of its receive window, which is
        config.WINDOW until task 5 and segment.checkWindow(protocol) afterward.
        Go-Back-N never needs it: its receive window is one segment.
        """
        self.protocol = protocol
        self.window = segment.checkWindow(protocol)
        self.sock = sock
        self.channelAddr = channelAddr
        self.buf = RdtBuffer(config.RCV_BUF)
        self.linger = min(2.0, 6 * config.RTO_INIT)
        self.lingerDone = threading.Event()

    def start(self):
        """Start the network thread.

        One loop: read a datagram, validate() it, and decide. Compare seqNum
        against firstEmpty() and branch on the protocol -- a receive window of
        one for Go-Back-N, of N for Selective Repeat. Every
        branch either acknowledges or deliberately says nothing, and which is
        which is the protocol; see each task for the rules.

        Task 5 adds one hazard worth knowing about now. When a gap is filled,
        several buffered segments become deliverable at once, and putSeqNum can
        block if the application has not kept up -- on this thread, which then
        stops reading the socket. That is not a bug to fix here; it is what
        flow control in task 3 exists to prevent. Keep the socket call and the
        delivery outside the buffer's Condition and it stays survivable.
        """
        self.sock.settimeout(0.005)
        threading.Thread(target=self._networkLoop, daemon=True).start()

    def _acceptSr(self, seg, expected):
        """Under buf.cv, return the logical index to ACK, or None to stay silent."""
        wire = seg.seqNum
        if wire < segment.space() and segment.inWindow(wire, expected, self.window):
            index = expected + segment.mask(wire - expected)
            if self.buf.get(index) is not None:
                segment.traceDrop(wire, "dup")
                return index
            if self.buf.putSeqNum(seg, index):
                return index
            # Physical capacity can be smaller than the protocol window.
            segment.traceDrop(wire, "window")
            return expected - 1 if expected > 0 else None

        previous = max(0, expected - self.window)
        if wire < segment.space() and segment.inWindow(wire, previous, expected - previous):
            segment.traceDrop(wire, "dup")
            return previous + segment.mask(wire - previous)
        segment.traceDrop(wire, "window")
        return None

    def _networkLoop(self):
        finSeq = None
        lingerUntil = None
        while lingerUntil is None or time.monotonic() < lingerUntil:
            try:
                data, _ = self.sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                self.buf.close()
                return
            seg = segment.decodeReceived(data)
            if seg is None:
                continue

            with self.buf.cv:
                expected = self.buf.firstEmpty()
                segment.traceRecv(seg, self.buf.base, self.buf.next, self.buf.freeSlots())
                flags = segment.FLAG_ACK
                if seg.flags == segment.FLAG_FIN:
                    if seg.length:
                        segment.traceDrop(seg.seqNum, "length")
                        continue
                    wanted = segment.mask(expected) if finSeq is None else finSeq
                    if seg.seqNum != wanted:
                        segment.traceDrop(seg.seqNum, "window")
                        continue
                    finSeq = wanted
                    last = finSeq
                    flags |= segment.FLAG_FIN
                elif seg.flags != 0:
                    number = seg.ackNum if seg.isAck else seg.seqNum
                    segment.traceDrop(number, "flags")
                    continue
                elif finSeq is not None:
                    segment.traceDrop(seg.seqNum, "window")
                    continue
                elif self.protocol == "sr":
                    last = self._acceptSr(seg, expected)
                    if last is None:
                        continue
                elif (seg.seqNum < segment.space() and segment.inWindow(seg.seqNum, expected, 1)
                      and self.buf.putSeqNum(seg, expected)):
                    last = expected
                else:
                    segment.traceDrop(seg.seqNum, "window")
                    if expected == 0:
                        continue
                    last = expected - 1
                base, end, room = self.buf.base, self.buf.next, self.buf.freeSlots()

            ack = RDTSegment(ackNum=segment.mask(last), flags=flags, rcvWin=room)
            try:
                self.sock.sendto(ack.pack(), self.channelAddr)
            except OSError:
                self.buf.close()
                return
            segment.traceSend(ack, base, end, room)
            if finSeq is not None and lingerUntil is None:
                lingerUntil = time.monotonic() + self.linger
                self.buf.close()
        self.lingerDone.set()

    def receive(self):
        """Return one segment's payload, in order, blocking until there is one.

        Return None once the sender has closed the connection and everything
        has been handed over. Each segment must be returned exactly once, ever,
        however many times it arrives.
        """
        with self.buf.cv:
            seg = self.buf.getNext()
            if seg is None:
                return None
            index = self.buf.base - 1
        segment.traceDeliver(index, seg.length)
        return seg.payload

    def waitClosed(self):
        """Block until the connection has been taken down, and report whether
        it was taken down cleanly.

        After acknowledging a FIN, do not exit immediately: if that
        acknowledgement is lost the sender will ask again, and there is nobody
        left to answer. Wait a bounded time, answer any further FIN, and only
        then return.
        """
        return self.lingerDone.wait(self.linger + config.RTO_INIT)


# ============================================================================
# GIVEN - do not modify anything below this line.
#
# Argument parsing, socket setup, registration with the channel and the writing
# of the output file, including the --slow pacing that fills the receive buffer.
# The grading script invokes exactly these options, and none of this is what the
# project is teaching, so it is handed to you rather than assigned.
# ============================================================================

def parseArgs(argv):
    ap = argparse.ArgumentParser(description="CMPT 371 Project 3 - RDT receiver")
    ap.add_argument("--channel", type=int, required=True,
                    help="the port channel.py printed for the receiver side")
    ap.add_argument("--out", required=True, help="write the received file here")
    ap.add_argument("--protocol", default="gbn", choices=("gbn", "sr"))
    ap.add_argument("--trace", default=None, help="write the event log here")
    ap.add_argument("--slow", type=int, default=0,
                    help="milliseconds the application spends on each segment")
    return ap.parse_args(argv)


def openSocket(channelPort):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((config.HOST, 0))
    # A generous receive buffer: a burst that arrives while this program is
    # busy elsewhere is otherwise dropped by the operating system, and looks
    # exactly like loss the channel never injected.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    # One empty datagram announces this end to the channel, which has no other
    # way to learn where to forward. Empty datagrams are never forwarded.
    sock.sendto(b"", (config.HOST, channelPort))
    return sock


IDLE_EXIT = 5.0  # seconds without a delivered segment before giving up


def application(receiver, outPath, slowMs, progress):
    """Drain delivered payloads into the output file, optionally slowly."""
    with open(outPath, "wb") as out:
        while True:
            payload = receiver.receive()
            if payload is None:
                return
            out.write(payload)
            out.flush()
            progress[0] = time.monotonic()
            if slowMs:
                time.sleep(slowMs / 1000.0)


def main(argv=None):
    args = parseArgs(argv if argv is not None else sys.argv[1:])
    if (not isinstance(segment.SEED, int) or isinstance(segment.SEED, bool)
            or segment.SEED <= 0):
        sys.exit("set SEED at the top of segment.py to your Canvas group number")
    segment.traceOpen(args.trace)

    sock = openSocket(args.channel)
    receiver = Receiver(sock, (config.HOST, args.channel), args.protocol)
    receiver.start()

    # The application runs on its own thread so that this one can notice a
    # stream that has stopped arriving. Graceful teardown is task 4; until it is
    # written, nothing ever makes receive() return None and this program would
    # otherwise hang after the last segment, failing the earlier tasks as well.
    # Whatever was delivered has already been written, and the grading script
    # compares the file, so exiting here loses nothing that was received.
    progress = [time.monotonic()]
    worker = threading.Thread(target=application,
                              args=(receiver, args.out, args.slow, progress),
                              daemon=True)
    worker.start()
    while worker.is_alive():
        worker.join(timeout=0.25)
        if time.monotonic() - progress[0] > IDLE_EXIT:
            break
    ok = receiver.waitClosed() if not worker.is_alive() else True
    sock.close()
    if not ok:
        print("transfer failed: the sender stopped before closing", file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
