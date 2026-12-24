import hashlib, json, os, random, socket
from protocol import *

PORT = 9000


class Session:
    def __init__(self, addr, isn):
        self.addr, self.isn = addr, isn
        self.my_isn = random.getrandbits(32)
        self.meta = None
        self.chunks = {}
        self.expected = 1
        self.report = None


def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", PORT))
    sock.settimeout(0.5)
    channel = Channel(sock)
    print(f"Mini-TCP Receiver ready on port {PORT}.")
    s = None

    def reply(flags, ack, payload=b""):
        channel.send(pack(s.my_isn, ack, flags, payload), s.addr)

    while True:
        try:
            raw, addr = sock.recvfrom(65535)
        except OSError:
            continue
        seq, ack, flags, _, payload, ok = unpack(raw)
        if not ok:
            if s and addr == s.addr and len(raw) > HEADER.size:
                n = (seq - s.isn) & 0xFFFFFFFF
                print(f"[CKSUM_ERR] Seq #{n} corrupted -> packet discarded.")
            continue

        if flags == SYN:
            if not s or (s.addr, s.isn) != (addr, seq):
                s = Session(addr, seq)
                channel.configure()
            reply(SYN | ACK, s.isn + 1)
            continue
        if not s or addr != s.addr:
            continue

        if flags & META:
            info = json.loads(payload)
            if info["type"] == "start":
                if s.meta is None:
                    s.meta = info
                    channel.configure(delay_ms=info["delay_ms"])
                reply(META | ACK, s.isn + 1)
            elif info["type"] == "end" and s.meta:
                if s.report is None:
                    s.report = save(s)
                reply(META | ACK, s.isn + s.expected, s.report)
        elif flags & DATA and s.meta:
            n = (seq - s.isn) & 0xFFFFFFFF
            if s.meta["mode"] == "raw":
                s.chunks[n] = payload
                continue
            if n == s.expected:
                s.chunks[n] = payload
                s.expected += 1
            else:
                kind = "DUPLICATE" if n < s.expected else "OUT_OF_ORDER"
                print(f"[{kind}] Expected Seq #{s.expected}, got #{n} -> discarded, resent ACK #{s.expected}.")
            reply(ACK, s.isn + s.expected)
        elif flags & FIN:
            reply(ACK, seq + 1)
            reply(FIN, seq + 1)


def save(s):
    name = "recv_" + os.path.basename(s.meta["name"])
    data = b"".join(s.chunks[k] for k in sorted(s.chunks))
    try:
        with open(name, "wb") as f:
            f.write(data)
    except OSError as e:
        print(f"[ERROR] cannot save file: {e}")
        return json.dumps({"size": 0, "sha256": ""}).encode()
    missing = (s.meta["size"] + MSS - 1) // MSS - len(s.chunks)
    extra = f" - missing {missing} packets" if missing else ""
    print(f"Saved {name} ({len(data)} bytes{extra}).")
    return json.dumps({"size": len(data), "sha256": hashlib.sha256(data).hexdigest()}).encode()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nBye.")
    except OSError as e:
        print(f"Cannot start receiver: {e}")
