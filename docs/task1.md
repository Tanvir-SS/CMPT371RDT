# Task 1 — Stop-and-wait over UDP

A successful transfer hands each file chunk to the receiver application once, in order. The sender keeps one segment until its matching ACK arrives. If the channel loses the data or its ACK, the sender reaches its retransmission deadline in both cases. The receiver distinguishes the two cases because only a lost ACK leaves it with data it has already accepted.

## Wire format and validation

The supplied 16-byte header and packing methods are used as provided. For sequence 7 and payload `b'abc'`, the 19-byte datagram has header `000000070000000000003b9300000003`. Its checksum field is 15251, and checking the whole datagram yields zero.

| Function in `segment.py` | Input, result, and behavior |
|---|---|
| `checksum(data)` | Reads the bytes as big-endian 16-bit words. An odd final byte gets a zero partner for the calculation. Sums the words, repeatedly adds the high carries back into the low 16 bits, and returns the 16-bit one's complement. |
| `RDTSegment.validate(data)` | Returns `"checksum"` on verification failure. With a good checksum, it checks for a complete header, reserved flags, and a declared length matching the payload. Returns `"length"`, `"flags"`, or `None` for success. All four defined flag combinations pass the flag check. |
| `decodeReceived(data)` | Shared by both network threads. Returns the unpacked segment on success. On rejection, emits CORRUPT for checksum failure or DROP for flags/length, then returns `None`. The diagnostic number comes from the received header when available and can itself be damaged. A short header gets `-1`. |

Checksum failure has priority even for a truncated datagram. For example, the two bytes `ff ff` verify to zero and produce `"length"`. A single byte `78` produces `"checksum"`. Unused fields default to zero on transmission. The validator ignores their values.

## Shared buffer

| Function in `segment.py` | Input, result, and behavior |
|---|---|
| `RdtBuffer.getNext(timeout=None)` | Waits for the actual slot at the logical base. Removes that segment, clears the slot, advances the base, wakes waiters, and returns the segment. Returns `None` on timeout or when closed with nothing in order to drain. |
| `RdtBuffer.putSeqNum(seg, index)` | Places a segment by absolute index and advances `next` to cover it. Returns `False` for a closed buffer, an occupied slot, or an index outside capacity. A successful insert wakes waiters and returns `True`. |
| `RdtBuffer.markAcked(index)` | Returns `False` for a missing segment. Otherwise marks it acknowledged, clears consecutive acknowledged slots from the base, wakes waiters, and returns `True`. |

Task 1 needs indexed insertion so the receiver can decide whether to ACK, and acknowledgment marking so the sender can release the only occupied slot. These methods implement their supplied contracts. The Task 1 receiver itself admits only the expected sequence number.

## Sender and receiver

| Function | Input, result, and behavior |
|---|---|
| `Sender.__init__(sock, channelAddr, protocol)` | Stores the UDP socket and channel address, allocates `config.WINDOW` buffer slots, limits admission to one, creates the sender lock, and initializes the deadline to `None`. Selecting SR still raises `NotImplementedError`. |
| `Sender.start()` | Sets a 5 ms socket timeout and starts the daemon network thread. |
| `Sender.send(payload)` | Reads the next logical index, masks it for the wire, and waits in `putNext` for room. Returns `False` if admission fails. After admission it sends the segment, arms the deadline, and returns `True`. |
| `Sender._transmit(seg)` | Sends the packed datagram, emits SEND with the effective window, and sets the deadline to `time.monotonic() + config.RTO_INIT`. Both first sends and retries use this method. |
| `Sender._networkLoop()` | Validates incoming datagrams and traces valid arrivals. Only a plain ACK matching the active base can mark the slot and clear the deadline. Each iteration checks the deadline, including when no packet arrives. Expiry emits TIMEOUT before resending the outstanding segment. |
| `Receiver.__init__(sock, channelAddr, protocol)` | Stores the UDP socket and channel address and allocates `config.RCV_BUF` slots. SR remains pending here too. |
| `Receiver.start()` | Sets the socket timeout and starts the daemon network thread. |
| `Receiver._networkLoop()` | Validates incoming bytes, traces valid arrivals, and accepts data matching `mask(buf.firstEmpty())` if insertion succeeds. ACKs advertise a snapshot of free slots. A duplicate or unexpected data segment produces DROP with reason `window` and repeats the last in-order ACK if one exists. Invalid datagrams receive no ACK. |
| `Receiver.receive()` | Removes the next in-order segment with `getNext`, emits DELIVER with its absolute index, and returns its payload bytes. Returns `None` if the buffer yields `None`. |

The receiver's `base` tracks application reads. Its `firstEmpty()` tracks network acceptance and can advance while the application is still writing the previous payload. A retry of accepted data therefore triggers another ACK even if the application has already removed the segment.

### Which thread can change what?

- On each endpoint, `buf.cv` protects the slots, `base`, `next`, `limit`, closure, and buffered ACK marks. Methods use the condition's reentrant lock so a caller can capture a consistent snapshot across buffer operations. Waiting releases the condition lock. Successful insertion, removal, and ACK marking notify waiters.
- The single sender application thread allocates indices. It waits for room **before** acquiring `Sender.lock`. That lock protects the deadline and serializes initial send, ACK processing, and retransmission. An admitted segment is eligible for acknowledgment only after its initial send has armed the deadline. An ACK can free a slot and wake the application while the network thread finishes clearing the old deadline under the lock.
- The receiver network thread alone admits data. The application thread alone removes it. ACK construction uses the window snapshot taken at the admission or discard decision. Both endpoints release the buffer condition before socket I/O. The supplied trace emitter owns its own output lock.

## Tests and observed results

From the `Rdt` directory, run:

```bash
python3.11 tests/test_task1.py
python3.11 checkSetup.py
```

The unit checks cover the reference header, odd-byte padding, carry folding, round trips, flags, malformed datagrams, rejection traces, and buffer operations. A delayed producer wakes a blocked reader after about 0.3 seconds. Additional checks exercise timeout, closure, draining, an empty base with a later slot present, and reuse of an acknowledged slot.

The integration tests launch the supplied channel, receiver, and sender as separate processes on loopback. Each transfer uses an isolated configuration with `WINDOW=1` and seed 35. The table records observed counts. The suite checks file bytes, logical delivery indices and lengths, channel decisions against sends, timeout/retry order, duplicate ACK responses, and both endpoint exit codes.

| Profile | Bytes | MSS | Runs | Data SEND per run | TIMEOUT per run | DELIVER per run |
|---|---:|---:|---:|---:|---:|---:|
| loss | 2,000 | 100 | 1 | 25 | 5 | 20 |
| corrupt | 2,000 | 100 | 1 | 33 | 13 | 20 |
| dup | 2,000 | 100 | 1 | 23 | 3 | 20 |
| clean, partial final segment | 2,050 | 100 | 1 | 21 | 0 | 21 |
| clean, empty file | 0 | 100 | 1 | 0 | 0 | 0 |
| clean, smaller MSS | 2,050 | 40 | 1 | 52 | 0 | 52 |
| hostile | 2,000 | 100 | 10 consecutive | 24 | 4 | 20 |

The final suite passed all 13 tests in 110.393 seconds. All 16 transfers matched and both endpoints exited 0 in each run. In the corrupt run, the receiver logged four corrupt data datagrams and the sender logged six corrupt ACKs. The smaller-MSS run delivered a final 10-byte segment. The empty-file run reached the supplied idle exit.

### One lost ACK in the loss run

The channel recorded `a ack 5 attempt 0   DROP policy`. The sender retried segment 5 when its 150 ms deadline expired.

```text
t_ms=000233 seed=35 ev=SEND    seq=5 ack=-1 flags=0x0 len=100 base=5 next=6 win=1
t_ms=000387 seed=35 ev=TIMEOUT seq=5 base=5 next=6
t_ms=000387 seed=35 ev=SEND    seq=5 ack=-1 flags=0x0 len=100 base=5 next=6 win=1
t_ms=000438 seed=35 ev=RECV    seq=-1 ack=5 flags=0x1 len=0 base=5 next=6 win=1
```

The receiver had already handed segment 5 to the application. Its retry produced DROP and another ACK. Receiver timestamps use the receiver's own trace origin.

```text
t_ms=000227 seed=35 ev=DELIVER seq=5 len=100
t_ms=000389 seed=35 ev=RECV    seq=5 ack=-1 flags=0x0 len=100 base=6 next=6 win=8
t_ms=000389 seed=35 ev=DROP    seq=5 reason=window
t_ms=000390 seed=35 ev=SEND    seq=-1 ack=5 flags=0x1 len=0 base=6 next=6 win=8
```

## Scope and limits

The default repository configuration still has `WINDOW=4` and `MSS=100`. The Task 1 sender caps its effective window at one even with a larger configured buffer. The clean GBN smoke transfer in `checkSetup.py` therefore exercises stop-and-wait. The checker reports `setup OK`, SR pending, and the expected warning for the missing final PDF.

Task 2 adds pipelining and cumulative retransmission. Task 3 adds sender enforcement of the advertised window and persist probing. Task 4 replaces the supplied two-second sender grace period and five-second receiver idle exit with reliable teardown and bounded failure handling. At this stage a permanently missing peer can leave the sender waiting, and exit status alone cannot prove final acknowledgment. The integration suite verifies the final ACK for nonempty files. Task 5 adds SR, modular window comparisons, and safe window limits. Full wraparound behavior has not been tested.
