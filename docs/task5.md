# Task 5 — Selective Repeat and sequence number wraparound

With Go-Back-N (GBN), a gap makes the receiver discard later data, so one timeout can require a whole window of retransmissions. With Selective Repeat (SR), the receiver keeps later segments, ACKs each one, and releases them to the application in order when the gap closes. The two protocols share the CLI, bounded buffers, flow control, failure handling, and FIN handshake.

## Modified implementation functions

| File and function | Inputs, result, and Task 5 change |
|---|---|
| `segment.py` · `inWindow(x, base, n)` | Returns whether the forward modular distance from the logical base to wire value `x` is less than `n`. |
| `segment.py` · `windowLimit(protocol)` | Returns the largest safe window for the selected protocol. The provided `checkWindow` enforces it. |
| `rdtSender.py` · `Sender.__init__(sock, channelAddr, protocol)` | Stores the protocol and checked window. Sizes the existing sender buffer with that window. |
| `Sender.send(payload)` | Returns success/failure as before. For SR, a successful initial send arms that segment’s deadline and starts the no-progress budget if idle. Other segments retain their deadlines. |
| `Sender._ackIndex(wire, base)` | Maps an ACK to a current transmitted index or a recently released index. Returns `None` for an inapplicable wire number. GBN recognizes its last cumulative ACK. SR recognizes the preceding window for duplicate window updates. |
| `Sender._processAck(received)` | Applies the advertised limit before tracing RECV. On a fresh SR ACK, clears the matching segment’s deadline, marks only that index, and updates the progress budget. GBN continues marking a cumulative range. A duplicate can update flow control while leaving timers alone. |
| `Sender._checkTimeout()` | Checks the no-progress bound. For SR data, scans transmitted slots and emits one TIMEOUT/SEND pair for each expired deadline, restarting only that deadline. GBN retains its single window timer. FIN uses the existing control timer in either protocol. |
| `rdtReceiver.py` · `Receiver.__init__(sock, channelAddr, protocol)` | Stores the checked protocol window. The application buffer still has `config.RCV_BUF` physical slots. |
| `Receiver._acceptSr(seg, expected)` | With the condition held, classifies the arriving wire number and returns an absolute index to ACK or `None` for silence. Inserts current-window data at its mapped index, individually re-ACKs accepted duplicates and traces their drop. |
| `Receiver._networkLoop()` | Routes SR data to indexed admission and masks the chosen ACK index for the wire. GBN uses modular membership in its one-segment receive window. Both use the original FIN/linger path. |

### Why the existing buffer suffices

`putSeqNum` admits an absolute index only inside physical capacity and into an empty slot. An early segment extends the occupied logical span. Its missing predecessors still have their own slots. Even if `freeSlots()` advertises zero because that span fills the buffer, the receiver can insert the missing predecessor into its reserved hole. `getNext` waits for the actual slot at the application base. Each successful read frees that slot and advances the absolute delivery index.

For SR, `firstEmpty()` supplies the current network base. An arrival in the current window is individually acknowledged after successful insertion or when its slot already contains the segment. An old arrival in the previous window is dropped with `reason=dup` and receives its own ACK again. An arrival in neither window gets no ACK. If current-window data cannot physically fit, the receiver can advertise room by repeating an ACK for the last accepted in-order index, if one exists. It never ACKs the rejected payload as stored.

On the sender, `markAcked` marks one logical slot and removes only the consecutively acknowledged run at the base. For outstanding 0, 1, and 2, ACK 2 silences timer 2 while 0 and 1 remain outstanding. ACK 0 advances the base to 1. ACK 1 then frees both 1 and 2. All three buffer methods were reused without edits.

### Sequence space and safe windows

Let `S = 2 ** SEQ_BITS`. Wire numbers repeat modulo `S`. Buffer indices, `nextSent`, and delivered indices increase throughout the file. Membership uses `(wire - base) % S < width`. Only after membership succeeds does an endpoint add the modular distance to the logical base. At three bits, the width-four window starting at 6 contains 6, 7, 0, and 1. Wire 0 maps to logical index 8. An ordinary comparison against 6 would discard it.

GBN accepts one next wire number at the receiver. Limiting the sender to `S - 1` ensures that if a whole window arrives and all its ACKs are lost, the receiver’s next expected number differs from the oldest retransmission. SR must distinguish two intervals of width N: the current window and the previous window whose data can still need another ACK. They are disjoint when `2N <= S`. Before the first complete window, the previous interval starts no earlier than logical zero. These bounds resolve the adjacent-window ambiguity assumed by the assignment. A packet delayed for an arbitrary number of complete cycles would require additional information to identify its age.

### Timers, locks, and teardown

The sender lock serializes initial transmission, ACK processing, timer checks, FIN, and failure. The buffer condition guards the slots, absolute indices, ACK marks, and admission limit. Under both locks an individual ACK invalidates its deadline and marks its slot before an awakened application can transmit. Timeout iteration ends at `nextSent`. A segment admitted by the application but still waiting for the sender lock is outside that range. The application waits for space without the sender lock. Socket I/O runs outside the buffer condition.

The initial SR deadline is the send time plus `RTO_INIT`. Expired unacknowledged segments are retried individually. A fresh ACK counts as progress even if it cannot yet slide the base. A duplicate or a retransmission cannot extend the `20 * RTO_INIT` failure budget. Both protocols cap admissions by the most recent applicable advertisement. A persist probe still requires an empty sender buffer, a zero limit, and an elapsed persist interval. An SR probe is ordinary individually timed data.

Closing still waits for all data slots to drain. The last-numbered SR ACK cannot close a connection across an earlier gap. FIN carries the masked next logical number. Only a matching FIN|ACK completes it. The existing receiver lingers for 900 ms with default settings and permits buffered in-order data to drain after FIN.

## Verification and measurements

Run from `Rdt` with loopback UDP access.

```bash
python3.11 tests/test_task5.py
python3.11 tests/test_task1.py
python3.11 tests/test_task2.py
python3.11 tests/test_task3.py
python3.11 tests/test_task4.py
python3.11 checkSetup.py
python3.11 -m py_compile *.py tests/test_task*.py
```

All eight Task 5 tests passed in 159.300 s. A focused rerun of the duplicate and slow-receiver test also passed after adding a timed-probe assertion and an explicit drain-after-FIN case. The trace checks reconstruct the absolute sender window, model receiver decisions, compare bytes and logical delivery lengths, and require both real endpoint processes to exit 0. They identify FIN by flags and the drained absolute data window. A wire number reused by FIN can also identify a real data timeout earlier in the same transfer.

**Current GBN and SR comparison.** All six runs used the same 20,000-byte input, seed 35, MSS 100, window 4, receive capacity 8, and 16 sequence bits. Every row has 200 original data sends, 200 distinct ordered deliveries, an identical output file, and sender/receiver exit status 0/0. Data time spans the first sender SEND to the ACK completing all data. Wall time includes launch, FIN, linger, and process cleanup. Total SEND adds data SEND and FIN SEND, matching a count of all sender SEND trace lines.

| Profile | Protocol | Data time (s) | Wall time (s) | Data retries | Data SEND | FIN SEND | Total SEND | Data TIMEOUT | FIN TIMEOUT |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| clean | GBN | 1.287 | 2.312 | 0 | 200 | 1 | 201 | 0 | 0 |
| clean | SR | 1.294 | 2.298 | 0 | 200 | 1 | 201 | 0 | 0 |
| loss | GBN | 14.783 | 15.834 | 277 | 477 | 1 | 478 | 70 | 0 |
| loss | SR | 6.742 | 7.790 | 47 | 247 | 1 | 248 | 47 | 0 |
| hostile | GBN | 26.177 | 27.253 | 485 | 685 | 1 | 686 | 122 | 0 |
| hostile | SR | 8.833 | 9.888 | 69 | 269 | 1 | 270 | 69 | 0 |

There were no retries on clean. SR saved 230 data sends on loss and 416 on hostile. Under hostile conditions SR stored 82 segments ahead of gaps, keeping them available for delivery once their predecessors arrived. These are measurements from individual runs. Process scheduling can affect the results.

**Individual ACK and timeout.** In the primary SR loss run, segment 1 arrived before segment 0. The receiver stored and ACKed 1, with the application base still at zero. Later the sender had four outstanding positions when timer 5 expired. Only segment 5 was resent for that timeout.

```text
t_ms=000000 seed=35 ev=RECV    seq=1 ack=-1 flags=0x0 len=100 base=0 next=0 win=8
t_ms=000000 seed=35 ev=SEND    seq=-1 ack=1 flags=0x1 len=0 base=0 next=2 win=6
```

```text
t_ms=000202 seed=35 ev=TIMEOUT seq=5 base=5 next=9
t_ms=000202 seed=35 ev=SEND    seq=5 ack=-1 flags=0x0 len=100 base=5 next=9 win=4
```

**Three-bit wraparound.** Each protocol delivered 200 segments through eight wire values on loss, with FIN at wire 0 and absolute data boundary 200. Both files matched and both pairs of endpoints exited 0.

| Protocol | Data time (s) | Data SEND | Data TIMEOUT | FIN SEND | FIN TIMEOUT |
|---|---:|---:|---:|---:|---:|
| GBN | 16.396 | 513 | 79 | 2 | 1 |
| SR | 7.038 | 248 | 48 | 1 | 0 |

With three bits, both endpoint constructors accepted window 4 and rejected SR window 5 through the provided `checkWindow`. GBN accepted window 5 and transferred a 2,100-byte file over clean with 21 data sends and FIN. The limit checks returned 7/4 for GBN/SR at three bits and 15/8 at four bits.

**Hardest run.** SR transferred **100,000 bytes** on hostile with four bits and window 4. All **1,000** deliveries had the correct absolute index and length. `cmp input output` returned **0** with no differences, and sender/receiver exited **0/0**. There were 1,427 data sends (1,000 originals and 427 individual retries), 427 data timeouts, two FIN sends and one FIN timeout. Data time was 53.686 s and wall time 54.769 s. The channel logged loss, corruption, and duplication in both directions. Both endpoints logged checksum rejection. The receiver stored 459 arrivals ahead of gaps and re-ACKed 245 previous-window duplicates.

At the first wrap the receiver associated wire 0 with logical 16:

```text
t_ms=000584 seed=35 ev=RECV    seq=0 ack=-1 flags=0x0 len=100 base=16 next=16 win=8
t_ms=000584 seed=35 ev=DELIVER seq=16 len=100
```

The last six receiver lines show logical delivery 999 followed by FIN at wire 8, which equals 1,000 modulo 16. The receiver answered the repeated FIN during linger.

```text
t_ms=053623 seed=35 ev=DELIVER seq=999 len=100
t_ms=053623 seed=35 ev=SEND    seq=-1 ack=7 flags=0x1 len=0 base=999 next=1000 win=7
t_ms=053702 seed=35 ev=RECV    seq=8 ack=-1 flags=0x2 len=0 base=1000 next=1000 win=8
t_ms=053703 seed=35 ev=SEND    seq=-1 ack=8 flags=0x3 len=0 base=1000 next=1000 win=8
t_ms=053842 seed=35 ev=RECV    seq=8 ack=-1 flags=0x2 len=0 base=1000 next=1000 win=8
t_ms=053842 seed=35 ev=SEND    seq=-1 ack=8 flags=0x3 len=0 base=1000 next=1000 win=8
```

**Backpressure, duplicates and failure.** With a one-slot receiver and `--slow 200`, the 1,500-byte SR loss transfer exercised 10 new zero-window probes after the persist interval, delivered all 15 payloads once, and completed after one FIN retry. A two-segment clean run accepted FIN with zero room and delivered the unread data before EOF. On dup, SR re-ACKed four previous-window arrivals and delivered exactly 20 segments. Killing the receiver mid-transfer made the SR sender exit **1 in 3.024 s**, within the 4.5 s subprocess watchdog.

**Regression and integrity.** All 36 prior tests passed: Task 1, 13 tests in 44.197 s; Task 2, seven in 58.611 s; Task 3, five in 48.100 s; Task 4, 11 in 190.943 s, including 10/10 successes on each of the six profiles. The setup checker passed both protocols and printed `setup OK` plus the expected missing-PDF warning. Compilation passed. The original configuration values and seed 35 remain in the working copy.

The new checks live in `tests/test_task5.py`. In `tests/test_task1.py`, `run_transfer` gained optional protocol and sequence-bit settings, and `data_events` now identifies FIN timeouts using the absolute empty data window. In `tests/test_task4.py`, `PeerFailure.run_failure` accepts a protocol so the same real receiver-kill experiment can exercise SR. Their previous defaults and GBN regression assertions are preserved. The existing empty-file timing check passed.
