# Task 4 — Graceful teardown

Task 4 gives the application an explicit end-of-stream signal. An empty payload in a FIN is control information. Once all file data is acknowledged, the sender transmits FIN and waits for the receiver’s matching FIN|ACK. Successful endpoints can now exit independently even for an empty file. The supplied two-second sender fallback and five-second receiver idle check remain in their original entry points.

## Handshake and synchronization

1. The application thread finishes calling `send` and enters `Sender.close()`. It waits on the sender buffer’s condition until all admitted slots are acknowledged or a failure closes the buffer. Before sending FIN, it checks that `base == buf.next == nextSent`. A previously admitted but unsent segment therefore cannot be skipped.
2. FIN uses `mask(buf.next)`, flag `0x02`, and zero payload length, ACK number, and receive window. It occupies no data slot and can be sent with a zero advertised window. Its first transmission increments the absolute `nextSent` once. Its retries keep the same number. The trace reports the drained **data** window, so FIN 200 shows `base=200 next=200`.
3. The receiver accepts a checksum-valid, empty FIN at `mask(buf.firstEmpty())`. It replies with `0x03`, the accepted FIN number as `ackNum`, current free slots, and an empty payload. It closes the receive buffer after sending that reply. The existing `receive()` continues handing out unread in-order data, then returns `None`. Only the receiver’s network thread admits segments. After accepting FIN it discards further data and answers copies of that FIN.
4. Only a validated, empty FIN|ACK matching the outstanding FIN completes the sender handshake. A data ACK, an early FIN|ACK, or one naming another sequence leaves termination pending. The network thread cancels the deadline and sets the sender’s completion event. The application then returns success to the provided main function.

The sender lock protects FIN, the sequence boundary, both protocol timer deadlines, and the failure reason. FIN transmission, timer setup, and FIN|ACK processing are serialized under this lock. The buffer condition protects admission, base/next, and closure. The application releases the condition while waiting for data ACKs and releases the sender lock before waiting for the final event. Network socket calls take place outside the buffer condition.

On the receiver, the accepted FIN number and linger deadline belong to the network thread. Buffer closure wakes the application. A separate event tells `waitClosed()` that the network thread completed linger. If a socket operation fails, the network thread closes the buffer and exits without signalling successful linger.

## Timing choices

- **Retransmission.** The existing GBN timer uses the fixed `RTO_INIT` of 150 ms. During teardown it emits one TIMEOUT and sends the saved FIN again. A lost final ACK produces the same sender behavior as a lost FIN.
- **Receiver linger.** The receiver remains available for `min(2.0, 6 * RTO_INIT)` seconds after its first FIN|ACK, **900 ms** by default. Six RTO intervals leave room for several retries plus channel delay. Duplicate FINs never extend the original deadline. After application drain, `waitClosed()` waits at most linger plus one RTO, **1.05 s** by default. It returns true only if the linger event was signalled.
- **Sender failure.** The no-progress interval is `20 * RTO_INIT`, **3.0 s** by default. It starts with the first outstanding data segment, an outstanding persist probe, or FIN. A cumulative data ACK that advances the base starts a fresh interval for remaining data. Later initial sends, retransmissions, and duplicate ACKs cannot extend it. On the first expired retransmission deadline at or beyond that interval, the sender records failure. Checking at RTO expiry can add up to approximately one RTO plus scheduling delay. Twenty intervals allow repeated losses without charging earlier losses to a transfer that keeps making progress.
- **Bounded close.** For `n` admitted slots at entry, the separate drain watchdog permits `(n + 1) * noProgressLimit`. FIN gets at most one more no-progress interval. This bounds both waits even if the network thread cannot complete them. At default window four the combined ceiling on the waits is 18 s. An unreachable peer normally trips the active no-progress timer much sooner. If the last advertised window was zero with no data outstanding, a pending payload first waits for the existing 500 ms persist interval.
- **Failure propagation.** Failure cancels the timers, closes the sender buffer, and sets the completion event. A blocked producer wakes and returns false. A producer that had already reserved a slot rechecks failure before its initial send. `close()` also returns false, so the provided main function reports failure and exits nonzero.

## Implementation changes

| Function | Inputs, result, and responsibility |
|---|---|
| `Sender.__init__(sock, channelAddr, protocol)` | Initializes the pending FIN, no-progress deadline, failure reason, and terminal event. |
| `Sender.send(payload)` | Returns a boolean. Checks terminal state after admission and starts both deadlines on the first outstanding send. |
| `Sender._transmit(seg)` | Sends one packed UDP datagram. Returns success or records a socket error and returns false. |
| `Sender._armTimer()` | Sets the retransmission and no-progress deadlines from the same monotonic timestamp. |
| `Sender._fail(reason)` | Records the terminal error and wakes buffer and completion waiters. |
| `Sender._processAck(received)` | Distinguishes the two ACK types, resets the failure interval on genuine data progress, and completes only a matching FIN handshake. |
| `Sender._checkTimeout()` | Fails on expired no-progress budget. Otherwise retries the outstanding data window or the outstanding FIN and restarts the RTO. |
| `Sender._networkLoop()` | Services ACKs and timers until completion or failure, including a receive-side socket error. |
| `Sender.close()` | Drains acknowledged data, sends FIN, waits for its ACK, and returns the terminal boolean result. |
| `Receiver.__init__(sock, channelAddr, protocol)` | Sets the linger duration and creates the linger-completion event. |
| `Receiver._networkLoop()` | Recognizes the expected FIN, replies, closes the receive buffer, and services repeated FINs until the fixed deadline. |
| `Receiver.waitClosed()` | Returns true on completed linger or false on bounded wait expiry. |

## Reproduction and regression compatibility

Run from `Rdt` with Python 3.11 and loopback UDP access.

```bash
python3.11 tests/test_task4.py
python3.11 tests/test_task1.py
python3.11 tests/test_task2.py
python3.11 tests/test_task3.py
python3.11 checkSetup.py
python3.11 -m py_compile *.py tests/test_task*.py
```

The new `tests/test_task4.py` uses the existing temporary-directory and subprocess helpers. It checks file bytes, every delivery index and length, FIN numbering, the final advancing data ACK before FIN, timeout/retry order, channel attempt counts, and both exit codes. It also drives the endpoints directly to check that a wrong ACK or early FIN cannot close them and that late data cannot enter a lingering receiver.

In `tests/test_task1.py`, the new `data_events` helper filters FIN, FIN|ACK, and FIN timeouts from earlier data-only checks. It preserves every DELIVER event, even those after FIN arrives. `Transfers.transfer` and `check_channel` count data and control transmissions separately. Checksum rejections from both directions are compared with the channel corruption decisions across all datagrams, including control segments. Per-data loss and corruption statistics still use the channel’s original sequence key. The empty-file test now requires the handshake. The Task 2 and 3 `transfer` helpers use the same data-event filter. Task 2 excludes the FIN sequence from its data transmission count. The earlier checksum, window, timer, exactly-once delivery, and persist checks remain in use.

## Observed transfers

The primary hostile run used seed 35, `WINDOW=4`, `RCV_BUF=8`, and `MSS=100`. All 20,000 bytes matched and all 200 logical segments were delivered in order. The sender recorded 685 data SENDs and one FIN. It completed the handshake 26.273 s after the first sender trace event. Wall time including startup and receiver linger was 27.269 s. Both processes exited 0.

```text
t_ms=026197 seed=35 ev=SEND    seq=200 ack=-1 flags=0x2 len=0 base=200 next=200 win=4
t_ms=026273 seed=35 ev=RECV    seq=-1 ack=200 flags=0x3 len=0 base=200 next=200 win=4
```

**Lost FIN.** On the loss profile, 1,300 bytes put FIN at index 13. The channel recorded `d seq 13 attempt 0   DROP policy`. The sender retried the same FIN after its deadline, and both endpoints exited 0.

```text
t_ms=000939 seed=35 ev=SEND    seq=13 ack=-1 flags=0x2 len=0 base=13 next=13 win=4
t_ms=001089 seed=35 ev=TIMEOUT seq=13 base=13 next=13
t_ms=001090 seed=35 ev=SEND    seq=13 ack=-1 flags=0x2 len=0 base=13 next=13 win=4
t_ms=001134 seed=35 ev=RECV    seq=-1 ack=13 flags=0x3 len=0 base=13 next=13 win=4
```

**Lost final ACK.** For 500 bytes on loss, the channel recorded `a ack 5 attempt 0   DROP policy`. The receiver trace shows why it must linger. The sender received the second FIN|ACK at 850 ms on its own trace clock. Both endpoints exited 0.

```text
t_ms=000638 seed=35 ev=RECV    seq=5 ack=-1 flags=0x2 len=0 base=5 next=5 win=8
t_ms=000638 seed=35 ev=SEND    seq=-1 ack=5 flags=0x3 len=0 base=5 next=5 win=8
t_ms=000801 seed=35 ev=RECV    seq=5 ack=-1 flags=0x2 len=0 base=5 next=5 win=8
t_ms=000801 seed=35 ev=SEND    seq=-1 ack=5 flags=0x3 len=0 base=5 next=5 win=8
```

The clean empty file closed at FIN 0 with zero deliveries and finished before the two-second fallback. The 2,050-byte input used FIN 21 and delivered a 50-byte last segment. With a one-slot receiver and a 200 ms application delay, a 200-byte transfer sent FIN 2 at window zero. The receiver observed FIN while full, accepted it, and delivered the remaining unread data before EOF. All three transfers produced exact output and exit status 0 at both endpoints.

### Repeated reliability checks

Each run used a 2,000-byte input (20 data segments), four sender slots, and seed 35. Every run checked file equality, ordered delivery indices and lengths, confirmed FIN and FIN|ACK, and both endpoint exit codes. Runs were consecutive within each profile.

| Profile | Successful runs |
|---|---:|
| clean | 10/10 |
| loss | 10/10 |
| corrupt | 10/10 |
| dup | 10/10 |
| reorder | 10/10 |
| hostile | 10/10 |

### Permanent peer loss and regressions

During a 100,000-byte clean transfer, the test killed its receiver after data ACKs had started, while the output was incomplete and before any FIN. The sender retried, reported failure, and exited **1 in 3.087 s** after receiver termination. A separate empty-file sender with no registered receiver retried FIN and exited **1 in 3.036 s**. The subprocess watchdog was 4.50 s in each case, allowing for startup, scheduling, a last in-flight ACK, or a pending persist interval.

The Task 4 integration and control suite passed 10 tests in 190.517 s, including the 60-run profile test. A final focused check covered failure between buffer admission and the first send, including an OS error whose text is empty. All three control-state tests passed on that run, bringing the total to 11 distinct Task 4 tests. The reservation was never transmitted, and both `send` and `close` returned false.

All 25 earlier tests passed: 13 Task 1 tests in 43.796 s, seven Task 2 tests in 58.281 s, and five Task 3 tests in 47.854 s. The 20,000-byte Task 3 slow-receiver regression delivered all 200 segments and exercised 44 persist probes. All Python files compiled. The setup checker exited 0 with `setup OK`, SR pending, and the expected missing-`readme.pdf` warning.

## Scope and limitations

The receiver cannot know whether the sender received its last FIN|ACK. The fixed linger covers several retries and always ends. If every final reply is lost through the entire linger period, the receiver can finish locally while the sender eventually reports failure. The original receiver CLI also retains its five-second idle fallback for transfers that never reach FIN. The successful runs above verified the explicit handshake.

Selective Repeat, per-segment timers, modular window limits, and full wraparound verification remain for Task 5. Congestion control is outside the submission scope.
