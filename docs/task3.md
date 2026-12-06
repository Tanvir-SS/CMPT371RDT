# Task 3 — Receiver-advertised flow control

An ACK tells the sender that the receiver accepted a segment. The receiving application may still be writing an earlier one. Each ACK therefore also carries `rcvWin`, the number of additional segments that fit in the receiver’s buffer. The sender starts with `config.WINDOW` slots and uses `min(config.WINDOW, rcvWin)` after an applicable ACK arrives.

## Changed sender functions

| Function in `rdtSender.py` | Inputs, result, and change from Task 2 |
|---|---|
| `Sender.__init__(sock, channelAddr, protocol)` | Initializes `probeAt` to `None`. The existing buffer limit supplies the initial window before either endpoint knows the receiver’s free space. |
| `_processAck(received)` | Takes a validated segment under the sender lock. For a plain ACK identifying transmitted data or repeating the last cumulative ACK, installs the capped advertisement through `setLimit` before emitting RECV or releasing slots. An advancing ACK still updates the GBN deadline. A duplicate can close or reopen the window while leaving the base and retransmission deadline alone. The method also arms or clears the persist deadline and returns no value. |
| `send(payload)` | Constructs and admits the next data segment with timed `putNext` calls. On timeout it checks whether a probe is due. A permitted forced insertion goes through the same socket send, trace, and GBN timer path as ordinary data. Returns `True` after transmission or `False` if the buffer is closed while waiting. |

The latest cumulative ACK names `base - 1` once the sender has acknowledged any data. Older reordered ACKs, ACKs beyond `nextSent`, and other segment types cannot change the limit. Both endpoints continue to validate the datagram before acting on its fields.

### Why the receiver needed no edit

The receiver takes its buffer snapshot after deciding whether to accept the arriving segment. It puts the snapshot’s `freeSlots()` value in the ACK header and SEND trace. A full buffer immediately rejects insertion. The receiver repeats the ACK for the last accepted in-order segment and retains the unread payloads. Before accepting any segments it has no ACK to repeat. The application’s existing `getNext()` removes a segment, advances its logical base, and frees a slot. The next ACK advertises that space.

### Persist and retransmission

- The **persist interval** starts when an applicable ACK leaves the effective window at zero and all transmitted data acknowledged. Another copy of that ACK leaves the original deadline running. If there is application data to send, `putNext` waits up to `config.PERSIST`. If the window closed partway through an earlier wait, the sender waits out the remaining interval before probing.
- On expiry, the sender may force one insertion only if the effective limit is still zero and the buffer is empty. The probe carries the next file payload with ordinary data flags. A full receiver can reject it and repeat its previous ACK. If the receiver has room, it accepts the payload and advertises its new free count. With a one-slot buffer, accepting a probe can immediately fill that slot again.
- The **GBN timeout** starts when a segment goes on the wire. If a probe or its ACK is lost, this timer resends the outstanding data after `RTO_INIT`. A probe already in the sender’s buffer bars a second forced insertion. Once an ACK advertises room, ordinary admissions resume.

### Threads and admission

The buffer condition protects the admission limit, slots, and logical indices. The sender lock protects `nextSent`, the GBN deadline, and `probeAt`. ACK processing holds both locks while setting the limit and releasing cumulatively acknowledged slots. A waiting producer therefore sees the updated limit when it wakes. Ordinary timed waits release the condition and hold no sender lock. After a timeout, the sender acquires the sender lock and then the condition to recheck the persist deadline, zero limit, empty buffer, and closure before forced insertion.

A successful `putNext` reserves one slot. If an ACK shrinks the window just before that segment’s first send, it keeps its reservation and the SEND records the current window. The single application thread must obtain fresh room for its next ordinary admission. ACK processing and retransmission cover only indices below `nextSent`. Socket I/O takes place outside the buffer condition.

## Reproducing the checks

From `Rdt`, run:

```bash
python3.11 tests/test_task3.py
python3.11 tests/test_task1.py
python3.11 tests/test_task2.py
python3.11 checkSetup.py
```

The new `tests/test_task3.py` checks the two slow-receiver transfers and uses the existing GBN trace checks for cumulative ACKs, ordered retry bursts, and receiver decisions. The sender tests exercise window capping, duplicate and future ACKs, retrying after a shrink, partial persist waits, and a shrink between admission and transmission.

In `tests/test_task1.py`, `run_transfer` gained optional receive capacity and receiver delay arguments. Its old defaults and assertions still apply. In `tests/test_task2.py`, `test_single_timer_and_transmitted_boundary` supplies a positive window on its mock ACKs. `check_sender` tracks the observed effective window, checks each retry against it, and allows for one prior reservation or a closed-window probe. It still reconstructs the entire transmitted range, checks the configured capacity, and verifies every timeout’s retry sequence.

## Observed results

All five Task 3 tests passed in 56.805 s. Both integration runs used the loss profile, seed 35, `WINDOW=4`, `MSS=100`, and `--slow 200`. Both endpoints exited 0 for each run. The output files matched byte-for-byte and the receiver delivered each index once, in order.

| Receive slots | Bytes | Sender data time | Data SEND | GBN TIMEOUT | New zero-window probes | DELIVER |
|---:|---:|---:|---:|---:|---:|---:|
| 8 | 20,000 | 38.823 s | 283 | 58 | 45 | 200 |
| 1 | 1,500 | 6.621 s | 24 | 6 | 10 | 15 |

Sender data time runs from the first SEND to receipt of the final advancing ACK. The receiver can still be draining its application buffer at that point. SEND includes retries. The probe column counts first sends of new data after a closed, idle persist interval. The one-slot transfer exercised both zero and one in the sender’s RECV traces.

### One zero-window probe and its retransmission

The receiver had eight unread segments, covering logical indices 5 through 12. It advertised zero in ACK 12.

```text
t_ms=000891 seed=35 ev=SEND    seq=-1 ack=12 flags=0x1 len=0 base=5 next=13 win=0
```

On the sender’s own trace clock, the first probe followed that ACK by 501 ms. A GBN timeout then retried the same 100-byte payload. ACK 13 advertised two slots and the sender immediately sent segment 14.

```text
t_ms=000940 seed=35 ev=RECV    seq=-1 ack=12 flags=0x1 len=0 base=12 next=13 win=0
t_ms=001441 seed=35 ev=SEND    seq=13 ack=-1 flags=0x0 len=100 base=13 next=14 win=0
t_ms=001593 seed=35 ev=TIMEOUT seq=13 base=13 next=14
t_ms=001594 seed=35 ev=SEND    seq=13 ack=-1 flags=0x0 len=100 base=13 next=14 win=0
t_ms=001641 seed=35 ev=RECV    seq=-1 ack=13 flags=0x1 len=0 base=13 next=14 win=2
t_ms=001641 seed=35 ev=SEND    seq=14 ack=-1 flags=0x0 len=100 base=14 next=15 win=2
```

## Regression and scope

All 13 Task 1 tests passed in 110.457 s, including ten consecutive hostile transfers. All seven Task 2 tests passed in 81.162 s, including the five 20,000-byte transfers and the checks for cumulative ACKs and complete GBN retry bursts. All Python files compiled. The supplied checker exited 0 with `setup OK`, SR pending, and its expected missing-`readme.pdf` warning.

The working configuration retains `WINDOW=4`, `RCV_BUF=8`, `MSS=100`, `RTO_INIT=0.15`, and `PERSIST=0.50`. Task 4 still owns FIN teardown and bounded peer-failure handling. The sender can wait indefinitely if the receiver disappears. Task 5 still owns Selective Repeat and sequence-space window rules. The supplied early shutdown remains in use.
