import heapq, itertools, os, random, struct, threading, time

SYN, ACK, FIN, DATA, META = 0x01, 0x02, 0x04, 0x08, 0x10
HEADER = struct.Struct("!IIBIHH")
MSS = 1000
RWND = 64 * MSS


def checksum(data: bytes) -> int:
    if len(data) % 2:
        data += b"\0"
    s = sum(struct.unpack("!%dH" % (len(data) // 2), data))
    while s >> 16:
        s = (s & 0xFFFF) + (s >> 16)
    return ~s & 0xFFFF


def pack(seq, ack, flags, payload=b"", window=RWND):
    args = (seq & 0xFFFFFFFF, ack & 0xFFFFFFFF, flags, window, len(payload))
    c = checksum(HEADER.pack(*args, 0) + payload)
    return HEADER.pack(*args, c) + payload


def unpack(raw):
    if len(raw) < HEADER.size:
        return 0, 0, 0, 0, b"", False
    seq, ack, flags, window, length, received = HEADER.unpack_from(raw)
    payload = raw[HEADER.size:]
    zeroed = raw[:HEADER.size - 2] + b"\0\0" + payload
    ok = checksum(zeroed) == received and length == len(payload)
    return seq, ack, flags, window, payload, ok


class Channel:
    HOLD = 0.003

    def __init__(self, sock):
        self.sock = sock
        self.queue, self.count = [], itertools.count()
        self.held = None
        self.cv = threading.Condition()
        self.configure()
        threading.Thread(target=self._run, daemon=True).start()

    def configure(self, loss=0.0, corrupt=0.0, delay_ms=0.0, reorder=0.0):
        with self.cv:
            self.loss, self.corrupt, self.reorder = loss, corrupt, reorder
            self.delay = delay_ms / 1000
            self.queue.clear()
            self.held = None
            self.drop_once = {int(x) for x in os.environ.get("DROP_SEQ", "").split(",") if x}

    def send(self, packet, addr, label=None):
        with self.cv:
            if label is not None:
                if label in self.drop_once or random.random() < self.loss:
                    self.drop_once.discard(label)
                    print(f"[LOSS] Seq #{label} dropped by channel")
                    return
                if random.random() < self.corrupt:
                    b = bytearray(packet)
                    bit = random.randrange(len(b) * 8)
                    b[bit // 8] ^= 1 << (bit % 8)
                    packet = bytes(b)
                    print(f"[CORRUPT] Seq #{label} bit flipped by channel")
                if self.held is None and random.random() < self.reorder:
                    self.held = (time.monotonic() + self.HOLD, packet, addr, label)
                    self.cv.notify()
                    return
            self._enqueue(packet, addr)
            if label is not None and self.held:
                print(f"[REORDER] Seq #{self.held[3]} delayed behind Seq #{label}")
                self._enqueue(*self.held[1:3])
                self.held = None

    def _enqueue(self, packet, addr):
        if not self.delay and not self.queue:
            self._transmit(packet, addr)
        else:
            heapq.heappush(self.queue, (time.monotonic() + self.delay, next(self.count), packet, addr))
            self.cv.notify()

    def _transmit(self, packet, addr):
        try:
            self.sock.sendto(packet, addr)
        except OSError:
            pass

    def _run(self):
        with self.cv:
            while True:
                now = time.monotonic()
                if self.held and self.held[0] <= now:
                    self._enqueue(*self.held[1:3])
                    self.held = None
                while self.queue and self.queue[0][0] <= now:
                    _, _, packet, addr = heapq.heappop(self.queue)
                    self._transmit(packet, addr)
                times = ([self.queue[0][0]] if self.queue else []) + ([self.held[0]] if self.held else [])
                self.cv.wait(max(0, min(times) - time.monotonic()) if times else None)

    def flush(self):
        while True:
            with self.cv:
                if not self.queue and not self.held:
                    return
            time.sleep(0.002)
