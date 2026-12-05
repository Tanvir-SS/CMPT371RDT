# Task 2 — Go-Back-N

Stop-and-wait leaves the sender idle while one chunk makes a round trip. Go-Back-N (GBN) lets the application send up to `config.WINDOW` chunks before it has to wait. An ACK names the highest consecutive segment the receiver has accepted. Later ACKs can therefore release several sender slots at once.

## Modified functions

| Function in `rdtSender.py` | Task 2 behavior |
|---|---|
| `Sender.__init__(sock, channelAddr, protocol)` | Initializes the sender with the full configured buffer capacity. The new absolute index `nextSent` starts at zero. The sender still has one lock and one deadline. |
| `send(payload)` | Admits the segment with `putNext`. After the UDP send succeeds, advances `nextSent`, traces SEND, and starts the timer if it was idle. Returns `True` on transmission or `False` if admission fails. More calls can proceed while there is room. |
| `_transmit(seg)` | Packs and sends one datagram. The caller records the corresponding SEND and controls when to arm the timer. This lets an entire retry burst share one deadline. |
| `_networkLoop()` | Validates incoming bytes. With the sender lock held, passes any valid segment to `_processAck` and checks the deadline on every iteration, including socket timeouts. |
| `_processAck(received)` | Traces the valid arrival and checks for a plain ACK whose wire number matches a transmitted outstanding segment. Calls `markAcked` on every logical index from the base through that match. Updates the deadline only when the base advances. |
| `_checkTimeout()` | At expiry, traces one TIMEOUT for the oldest outstanding segment. Fetches each transmitted segment from the buffer, sends it in order, and restarts the deadline once after the burst. |

The private methods act through side effects and return no value. The receiver and segment module carry forward the approved Task 1 implementation. In `tests/test_task1.py`, only `run_transfer` gained optional window and sender-timeout arguments. The existing defaults and assertions are preserved. `tests/test_task2.py` adds the GBN checks and measurements below.

## Window, timer, and thread synchronization

- **Admission.** The buffer condition guards the slots, ACK marks, `base`, `next`, and admission limit. `base` is the oldest unacknowledged index. The single application thread waits inside `putNext` when `next - base` reaches the limit. The wait releases the buffer condition, and the application holds no sender lock while it waits. `markAcked` frees slots and wakes it.
- **Transmission.** `Sender.lock` protects `nextSent` and `deadline`. `buf.next` advances on admission. `nextSent` advances only after the initial socket send succeeds, while ACK and timeout processing are excluded by the sender lock. Sender traces use `nextSent` as their `next` field. Both ACK matching and retry iteration use the half-open range `[base, nextSent)`. An admitted segment can therefore wait safely for the sender lock while the network thread handles an earlier timeout.
- **One deadline.** Sending into an empty transmitted window arms the timer for `time.monotonic() + config.RTO_INIT`. Additional initial sends leave it running. A cumulative ACK that advances the base restarts it for the new oldest segment, or clears it if the transmitted window is empty. Stale and inapplicable ACKs leave it alone. A timeout resends the whole range before setting the next deadline. The network thread polls with the existing 5 ms socket timeout.
- **Lock order.** ACK processing can free several slots. The application can wake and admit its next segment during that process, but it must acquire the sender lock to transmit. The network thread completes the ACK or the whole retry burst before releasing that lock. Each socket operation runs outside the buffer condition.
- **Reception.** The receiver accepts only `buf.firstEmpty()`, its next missing network segment. Previously accepted chunks can sit in the buffer until the application reads them at `buf.base`. A future or duplicate arrival is discarded with `reason=window` and repeats the last in-order ACK. Before segment zero arrives, there is no ACK to repeat. Since later chunks beyond a gap are discarded, resending the entire outstanding range lets the receiver rebuild that run in order.

## Reproducing the checks

Run from the `Rdt` directory with Python 3.11 and loopback UDP access.

```bash
python3.11 tests/test_task2.py
python3.11 tests/test_task1.py
python3.11 checkSetup.py
```

The Task 2 suite measures five transfers through the supplied channel. It reconstructs the transmitted window from original sends and advancing ACKs, checks every timeout against its entire ordered retry burst, and checks every receiver ACK against the last accepted sequence. Each file contains the same 20,000 bytes split into 200 segments, with MSS 100 and seed 35. The observed peak outstanding count reached the configured window in each run.

Two targeted checks cover interleavings that channel timing cannot guarantee. One uses a controlled clock with three transmitted segments and a fourth admitted into the buffer. An ACK for the fourth is ignored. An ACK for the second frees the first two slots. An expired timer resends only the third. Its eventual ACK stops the timer even while the fourth is queued. The other check delivers segment 1 to an empty receiver and verifies a window drop, zero buffered segments, and no ACK.

## Observed results

All seven Task 2 tests passed in 78.793 s. Each transfer produced a byte-identical file, 200 distinct in-order deliveries, and exit status 0 at both endpoints. Data time runs from the first sender SEND through receipt of the final advancing ACK, using one trace clock. Total time is monotonic wall time around the transfer helper, including process startup, the supplied shutdown waits, and cleanup.

| Profile | Window | File bytes | Data time (s) | Total time (s) | Data SEND | TIMEOUT | DELIVER |
|---|---:|---:|---:|---:|---:|---:|---:|
| loss | 1 | 20,000 | 16.301 | 21.612 | 247 | 47 | 200 |
| loss | 4 | 20,000 | 14.755 | 19.876 | 477 | 70 | 200 |
| clean | 4 | 20,000 | 1.257 | 6.581 | 200 | 0 | 200 |
| clean | 8 | 20,000 | 0.644 | 5.822 | 200 | 0 | 200 |
| reorder | 4 | 20,000 | 19.729 | 24.855 | 573 | 94 | 200 |

On loss, increasing the window from one to four saved 1.546 s of data time. Pipelining overlapped round trips, but the 70 timeouts caused 277 repeat transmissions at window four. At window one the 47 timeouts caused 47 repeats. On clean, both widths sent each segment once. Eight slots cut the data time by about half. These are individual WSL2 observations. The tests assert protocol behavior and file equality without imposing a speedup threshold.

### One timeout resends the whole window

The primary loss run recorded one timeout for segment 1. The four sends that immediately followed cover every outstanding index through 4.

```text
t_ms=000197 seed=35 ev=TIMEOUT seq=1 base=1 next=5
t_ms=000197 seed=35 ev=SEND    seq=1 ack=-1 flags=0x0 len=100 base=1 next=5 win=4
t_ms=000197 seed=35 ev=SEND    seq=2 ack=-1 flags=0x0 len=100 base=1 next=5 win=4
t_ms=000197 seed=35 ev=SEND    seq=3 ack=-1 flags=0x0 len=100 base=1 next=5 win=4
t_ms=000197 seed=35 ev=SEND    seq=4 ack=-1 flags=0x0 len=100 base=1 next=5 win=4
```

### A later ACK releases two slots

The channel dropped ACK 14. The sender received ACK 15 while its base was 14. Its next SEND shows the new base of 16 and fresh data at index 18.

```text
a ack 14 attempt 0   DROP policy
t_ms=001154 seed=35 ev=RECV    seq=-1 ack=15 flags=0x1 len=0 base=14 next=18 win=4
t_ms=001154 seed=35 ev=SEND    seq=18 ack=-1 flags=0x0 len=100 base=16 next=19 win=4
```

### A receiver with free space still discards a future segment

On reorder, the receiver had accepted segment 0 and was waiting for 1. Segment 2 arrived while all eight application-buffer slots were free. The receiver discarded 2 and repeated ACK 0.

```text
t_ms=000005 seed=35 ev=RECV    seq=2 ack=-1 flags=0x0 len=100 base=1 next=1 win=8
t_ms=000005 seed=35 ev=DROP    seq=2 reason=window
t_ms=000005 seed=35 ev=SEND    seq=-1 ack=0 flags=0x1 len=0 base=1 next=1 win=8
```

## Regression and scope

All 13 Task 1 tests passed in 110.277 s, including all 16 transfers and the ten consecutive hostile runs. The setup checker exited 0 with `setup OK`, SR pending, and the expected missing-`readme.pdf` warning. The working configuration retains `WINDOW=4`, `MSS=100`, and seed 35.

The receiver advertises free space in ACKs. Sender-side flow control and persist probing belong to Task 3. Task 4 replaces the two-second sender grace period and five-second receiver idle exit with reliable teardown and bounded failure handling. A permanently unreachable peer can still leave the sender blocked on a full window. Task 5 adds SR, modular window rules, and wraparound verification. Congestion control is outside the project scope.
