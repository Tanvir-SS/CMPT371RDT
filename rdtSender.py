# Name: Tanvir Singh Shergill (301371285), Harshit (Harry) Gupta (301370089), Neil Doknjas (301586168)
"""The sending half of the protocol: Go-Back-N and Selective Repeat.

Stop-and-wait is Go-Back-N with a window of one, so build task 1 in a way that
task 2 can widen rather than replace.

Everything below the GIVEN line is written for you, including the argument
parser and the reading of the input file. Implement the class above it.
"""

import argparse
import socket
import sys
import threading
import time

import config
import segment
from segment import RDTSegment, RdtBuffer


class Sender:
    """One direction of a connection, from the application into the channel.

    Two threads. The application thread calls send() and close(); the network
    thread you start in start() owns the socket, receives acknowledgements and
    runs the retransmission timers. They share the window, so decide which lock
    protects which variable and write it down here -- you will be asked.
    """

    def __init__(self, sock, channelAddr, protocol):
        """Set up the window and the timers.

        The window is a segment.RdtBuffer. Size it with config.WINDOW for now.
        In task 5 you replace that with segment.checkWindow(protocol), which
        returns the same number but refuses to run when the configured window is
        too wide for the sequence space; leave it as config.WINDOW until you
        have written windowLimit, because checkWindow asks windowLimit for the
        answer and cannot work before it exists.

        The buffer owns base, next and the segments themselves, so this class
        never touches slots directly: it calls putNext to admit a segment, get
        to fetch one for retransmission, markAcked when an ACK arrives, and
        setLimit when flow control or congestion control narrows the window.

        Beside it you need the receiver's advertised window and your timer
        deadlines, and one threading.Lock of your own to protect them. That lock
        is yours and is not the buffer's: RdtBuffer has its own Condition
        guarding slots, base and next, and never needs yours. Two primitives,
        two jobs -- a Condition where a thread has to wait for the buffer to
        change, a plain Lock where it only has to read and write your own
        fields without another thread doing so at the same time.

        The indices the buffer keeps never wrap; reduce them into the sequence
        space only when a segment is built, so exactly one place in your code
        has to think about wrapping.

        Timers are deadlines, not threads. Keep the time by which an ACK must
        arrive, and None when no timer is running: one deadline for the whole
        window under Go-Back-N, one per segment under Selective Repeat --
        RDTSegment already has a `deadline` attribute for exactly that.
        Cancelling a timer is then an assignment. The value is config.RTO_INIT
        and it does not change; measuring the path is the bonus.
        """
        self.protocol = protocol
        self.window = segment.checkWindow(protocol)
        self.sock = sock
        self.channelAddr = channelAddr
        self.buf = RdtBuffer(self.window)
        self.lock = threading.Lock()
        # One past the last initial send. buf.next may include an unsent segment.
        self.nextSent = 0
        self.deadline = None
        self.probeAt = None  # Earliest probe while the window is closed and idle.
        self.noProgressLimit = 20 * config.RTO_INIT
        self.giveUpAt = None
        self.fin = None
        self.failed = None
        self.finished = threading.Event()

    def start(self):
        """Start the network thread.

        That thread is one loop and nothing else. Give the socket a short
        timeout -- a few milliseconds -- so it wakes whether or not a datagram
        arrived, and each time round:

            * if a datagram arrived, validate it and act on it: an ACK marks
              its segment, may advance base, and clears that segment's
              deadline. Task 3 also reads rcvWin off it and calls setLimit.
            * then compare time.monotonic() against the deadlines you kept and
              retransmit whatever has expired, emitting traceTimeout first.

        Do the socket call outside the buffer's Condition, never inside it.
        """
        self.sock.settimeout(0.005)
        threading.Thread(target=self._networkLoop, daemon=True).start()

    def send(self, payload):
        """Hand one segment's worth of data to the protocol.

        Blocks while the window is full, and returns True once the segment has
        been accepted for transmission, or False if the transfer has failed.

        One exception to blocking: if the receiver has advertised a window of
        zero and nothing is outstanding, no acknowledgement will ever arrive to
        reopen it, because there is nothing left to acknowledge. After
        config.PERSIST seconds, transmit anyway.
        """
        # Only the application thread advances next. It may wait for room
        # without holding the lock that the network thread needs to process ACKs.
        with self.buf.cv:
            index = self.buf.next
        seg = RDTSegment(seqNum=segment.mask(index), payload=payload)
        timeout = config.PERSIST
        while not self.buf.putNext(seg, timeout=timeout):
            with self.lock, self.buf.cv:
                if self.buf.closed:
                    return False
                timeout = config.PERSIST
                if self.buf.limit == 0 and self.buf.next == self.buf.base and self.probeAt is not None:
                    timeout = self.probeAt - time.monotonic()
                    if timeout <= 0:
                        self.buf.putNext(seg, force=True)
                        break
        with self.lock:
            # Admission reserves this slot. A subsequent shrink affects the next admission.
            if self.failed is not None or self.fin is not None or not self._transmit(seg):
                return False
            self.nextSent = index + 1
            self.probeAt = None
            with self.buf.cv:
                base, win = self.buf.base, self.buf.limit
            segment.traceSend(seg, base, self.nextSent, win)
            if self.protocol == "sr":
                now = time.monotonic()
                seg.deadline = now + config.RTO_INIT
                if self.giveUpAt is None:
                    self.giveUpAt = now + self.noProgressLimit
            elif self.deadline is None:
                self._armTimer()
        return True

    def _transmit(self, seg):
        """Send one datagram while the caller holds self.lock."""
        try:
            self.sock.sendto(seg.pack(), self.channelAddr)
        except OSError as exc:
            self._fail(str(exc))
            return False
        return True

    def _armTimer(self):
        now = time.monotonic()
        self.deadline = now + config.RTO_INIT
        self.giveUpAt = now + self.noProgressLimit

    def _fail(self, reason):
        """Record a terminal error and release both kinds of waiter under self.lock."""
        self.failed = reason
        self.deadline = self.giveUpAt = self.probeAt = None
        self.buf.close()
        self.finished.set()

    def _ackIndex(self, wire, base):
        """Map an applicable ACK to a transmitted or recently released index."""
        if wire >= segment.space():
            return None
        if segment.inWindow(wire, base, self.nextSent - base):
            return base + segment.mask(wire - base)
        history = self.window if self.protocol == "sr" else 1
        previous = max(0, base - history)
        if segment.inWindow(wire, previous, base - previous):
            return previous + segment.mask(wire - previous)
        return None

    def _processAck(self, received):
        """Apply an advertisement and acknowledge data or FIN under self.lock."""
        with self.buf.cv:
            base = self.buf.base
            finAck = segment.FLAG_FIN | segment.FLAG_ACK
            if self.fin is not None or received.flags == finAck:
                matches = (self.fin is not None and received.flags == finAck
                           and received.ackNum == self.fin.seqNum and received.length == 0)
                if matches:
                    self.buf.setLimit(min(self.window, received.rcvWin))
                end = self.buf.next if self.fin is not None else self.nextSent
                segment.traceRecv(received, base, end, self.buf.limit)
                if matches:
                    self.deadline = self.giveUpAt = None
                    self.finished.set()
                else:
                    number = received.ackNum if received.isAck else received.seqNum
                    segment.traceDrop(number, "length" if received.flags == finAck and received.length else "window")
                return
            ack = None
            if received.flags == segment.FLAG_ACK:
                ack = self._ackIndex(received.ackNum, base)
                if ack is not None:
                    self.buf.setLimit(min(self.window, received.rcvWin))
            segment.traceRecv(received, base, self.nextSent, self.buf.limit)
            if received.flags != segment.FLAG_ACK:
                number = received.ackNum if received.isAck else received.seqNum
                segment.traceDrop(number, "flags")
                return
            if ack is None:
                segment.traceDrop(received.ackNum, "window")
                return
            if ack < base or self.buf.get(ack).acked:
                segment.traceDrop(received.ackNum, "window")
            elif self.protocol == "sr":
                self.buf.get(ack).deadline = None
                self.buf.markAcked(ack)
                if self.buf.base == self.nextSent:
                    self.giveUpAt = None
                else:
                    self.giveUpAt = time.monotonic() + self.noProgressLimit
            else:
                for index in range(base, ack + 1):
                    self.buf.markAcked(index)
                if ack + 1 == self.nextSent:
                    self.deadline = self.giveUpAt = None
                else:
                    self._armTimer()

            if self.buf.limit == 0 and self.buf.base == self.nextSent:
                if self.probeAt is None:
                    self.probeAt = time.monotonic() + config.PERSIST
            else:
                self.probeAt = None

    def _checkTimeout(self):
        """Service the current protocol's timers under self.lock."""
        if self.giveUpAt is None:
            return
        now = time.monotonic()
        if now >= self.giveUpAt:
            self._fail("no acknowledgement progress")
            return
        with self.buf.cv:
            base, win = self.buf.base, self.buf.limit
        if self.protocol == "sr" and self.fin is None:
            for index in range(base, self.nextSent):
                seg = self.buf.get(index)
                if seg.deadline is None or now < seg.deadline:
                    continue
                segment.traceTimeout(seg.seqNum, base, self.nextSent)
                if not self._transmit(seg):
                    return
                segment.traceSend(seg, base, self.nextSent, win)
                seg.deadline = time.monotonic() + config.RTO_INIT
            return
        if now < self.deadline:
            return
        if self.fin is not None:
            segment.traceTimeout(self.fin.seqNum, base, base)
            if not self._transmit(self.fin):
                return
            segment.traceSend(self.fin, base, base, win)
        else:
            segment.traceTimeout(segment.mask(base), base, self.nextSent)
            for index in range(base, self.nextSent):
                seg = self.buf.get(index)
                if not self._transmit(seg):
                    return
                segment.traceSend(seg, base, self.nextSent, win)
        self.deadline = time.monotonic() + config.RTO_INIT

    def _networkLoop(self):
        while not self.finished.is_set():
            try:
                data, _ = self.sock.recvfrom(65535)
            except socket.timeout:
                data = None
            except OSError as exc:
                with self.lock:
                    if not self.finished.is_set():
                        self._fail(str(exc))
                return

            received = segment.decodeReceived(data) if data is not None else None
            with self.lock:
                if self.finished.is_set():
                    return
                if received is not None:
                    self._processAck(received)
                self._checkTimeout()

    def close(self):
        """Wait for every segment to be acknowledged, then take the connection
        down: send a FIN, retransmit it if it is lost, and return True once it
        has been acknowledged. Return False if the connection could not be
        closed. Must return within a bounded time in either case.
        """
        # The sole application thread has finished admitting data. Each of
        # the remaining slots may need a full progress interval to drain.
        with self.buf.cv:
            drainLimit = (self.buf.outstanding() + 1) * self.noProgressLimit
            drained = self.buf.cv.wait_for(
                lambda: self.buf.base == self.buf.next or self.buf.closed, drainLimit)
        with self.lock:
            if self.failed is not None:
                return False
            if self.fin is None:
                with self.buf.cv:
                    base, end, win = self.buf.base, self.buf.next, self.buf.limit
                if not drained or base != end or end != self.nextSent:
                    self._fail("data did not drain before FIN")
                    return False
                self.buf.close()
                self.fin = RDTSegment(seqNum=segment.mask(end), flags=segment.FLAG_FIN)
                if not self._transmit(self.fin):
                    return False
                self.nextSent += 1  # FIN consumes an index outside the data buffer.
                segment.traceSend(self.fin, base, end, win)
                self.probeAt = None
                self._armTimer()
        self.finished.wait(self.noProgressLimit)
        with self.lock:
            if not self.finished.is_set():
                self._fail("FIN was not acknowledged")
            return self.failed is None


# ============================================================================
# GIVEN - do not modify anything below this line.
#
# Argument parsing, socket setup and the reading of the input file. The grading
# script invokes exactly these options, and none of this is what the project is
# teaching, so it is handed to you rather than assigned.
# ============================================================================

def parseArgs(argv):
    ap = argparse.ArgumentParser(description="CMPT 371 Project 3 - RDT sender")
    ap.add_argument("--channel", type=int, required=True,
                    help="the port channel.py printed for the sender side")
    ap.add_argument("--in", dest="inPath", required=True, help="file to send")
    ap.add_argument("--protocol", default="gbn", choices=("gbn", "sr"))
    ap.add_argument("--trace", default=None, help="write the event log here")
    return ap.parse_args(argv)


def openSocket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((config.HOST, 0))
    # A generous receive buffer: a burst of acknowledgements that arrives while
    # this program is busy elsewhere is otherwise dropped by the operating
    # system, and looks exactly like loss the channel never injected.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    return sock


def main(argv=None):
    args = parseArgs(argv if argv is not None else sys.argv[1:])
    if (not isinstance(segment.SEED, int) or isinstance(segment.SEED, bool)
            or segment.SEED <= 0):
        sys.exit("set SEED at the top of segment.py to your Canvas group number")
    segment.traceOpen(args.trace)

    data = open(args.inPath, "rb").read()
    sock = openSocket()
    sender = Sender(sock, (config.HOST, args.channel), args.protocol)
    sender.start()
    for i in range(0, len(data), config.MSS):
        if not sender.send(data[i:i + config.MSS]):
            break
    try:
        ok = sender.close()
    except NotImplementedError:
        # Graceful teardown is task 4. Until it is written, give the last window
        # time to be acknowledged and then exit cleanly, so that the tasks
        # before it are still graded on the bytes that arrived rather than on
        # how the connection ended. This costs two seconds and nothing else.
        time.sleep(2.0)
        ok = True
    sock.close()
    if not ok:
        print("transfer failed: %s" % (getattr(sender, "failed", None) or "unknown"),
              file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
