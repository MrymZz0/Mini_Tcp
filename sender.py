import hashlib, json, math, os, random, socket, sys, time
from protocol import *

SERVER = ("127.0.0.1", 9000)
MIN_RTO, MAX_RTO, MAX_TRIES, MAX_TIMEOUTS = 0.02, 2.0, 5, 15


class ConnectionFailed(Exception):
    pass


class RttEstimator:
    def __init__(self):
        self.est = self.dev = None
        self.rto = 0.5

    def sample(self, s):
        if self.est is None:
            self.est, self.dev = s, s / 2
        else:
            self.dev = 0.75 * self.dev + 0.25 * abs(s - self.est)
            self.est = 0.875 * self.est + 0.125 * s
        self.reset()

    def reset(self):
        if self.est is not None:
            self.rto = min(MAX_RTO, max(self.est + 4 * self.dev, self.est + 0.005, MIN_RTO))

    def backoff(self):
        self.rto = min(MAX_RTO, self.rto * 2)


DASHBOARD_ENABLED = False

class Transfer:
    def __init__(self, sock, channel, name, data, mode, delay_ms):
        self.sock, self.channel = sock, channel
        self.name, self.data, self.mode, self.delay_ms = name, data, mode, delay_ms
        self.chunks = [data[i:i + MSS] for i in range(0, len(data), MSS)]
        self.isn = random.getrandbits(32)
        self.rtt = RttEstimator()
        self.sent = self.rtx = self.fast = self.timeouts = self.sent_bytes = 0
        self.history = []
        self.cc_algo = os.environ.get("MINITCP_CC", "reno").lower()
        self.ctrl_wait = max(0.5, 2 * delay_ms / 1000 + 0.2)

    def recv(self, timeout):
        self.sock.settimeout(max(0.0005, timeout))
        try:
            raw, addr = self.sock.recvfrom(65535)
        except OSError:
            return None
        pkt = unpack(raw)
        return pkt if addr == SERVER and pkt[5] else None

    def request(self, packet, accept, label=None):
        for attempt in range(1, MAX_TRIES + 1):
            self.channel.send(packet, SERVER)
            end = time.monotonic() + self.ctrl_wait
            while time.monotonic() < end:
                pkt = self.recv(end - time.monotonic())
                if pkt and accept(pkt):
                    return pkt
            if label:
                self.timeouts += label == "SYN"
                print(f"[CONN] Sending {label} (attempt {attempt}/{MAX_TRIES})... TIMEOUT"
                      + (" -> Aborted." if attempt == MAX_TRIES else ""))
        raise ConnectionFailed

    def connect(self):
        synack = self.request(pack(self.isn, 0, SYN),
                              lambda p: p[2] == SYN | ACK and p[1] == (self.isn + 1) & 0xFFFFFFFF, "SYN")
        self.peer_isn, self.rwnd = synack[0], synack[3]
        self.channel.send(pack(self.isn + 1, self.peer_isn + 1, ACK), SERVER)
        if self.mode != "raw":
            print("[CONN] SYN -> SYN-ACK -> ACK (ESTABLISHED)")
        info = {"type": "start", "mode": self.mode, "name": os.path.basename(self.name),
                "size": len(self.data), "delay_ms": self.delay_ms}
        self.request(pack(self.isn + 1, 0, META, json.dumps(info).encode()),
                     lambda p: p[2] == META | ACK, "META")

    def send_data(self, n):
        chunk = self.chunks[n - 1]
        self.sent += 1
        self.sent_bytes += len(chunk)
        self.channel.send(pack(self.isn + n, self.peer_isn + 1, DATA, chunk), SERVER, label=n)

    def send_raw(self):
        for n in range(1, len(self.chunks) + 1):
            self.send_data(n)
            if n % 32 == 0:
                time.sleep(0.001)
        self.channel.flush()

    def send_reliable(self):
        gbn = self.mode == "gbn"
        total = len(self.chunks)
        base = nxt = 1
        cwnd, ssthresh = MSS, 16 * MSS
        dups = consecutive = 0
        recovery = False
        deadline = None
        sent_at, resent = {}, set()
        start = time.monotonic()

        def record():
            if gbn:
                self.history.append((time.monotonic() - start, cwnd, ssthresh))

        def transmit(n):
            if n in sent_at:
                self.rtx += 1
                resent.add(n)
            sent_at[n] = time.monotonic()
            self.send_data(n)

        record()
        while base <= total:
            window = max(1, int(min(cwnd, self.rwnd) // MSS)) if gbn else 1
            while nxt <= total and nxt < base + window:
                transmit(nxt)
                nxt += 1
                if deadline is None:
                    deadline = time.monotonic() + self.rtt.rto

            pkt = self.recv(deadline - time.monotonic())
            if pkt and pkt[2] == ACK:
                ack = (pkt[1] - self.isn) & 0xFFFFFFFF
                self.rwnd = pkt[3]
                if base < ack <= total + 1 and ack - 1 in sent_at:
                    acked = range(base, ack)
                    if any(n in resent for n in acked):
                        print(f"[ACK] Seq #{ack - 1} confirmed")
                        self.rtt.reset()
                    else:
                        self.rtt.sample(time.monotonic() - sent_at[ack - 1])
                    base = ack
                    nxt = max(nxt, base)
                    dups = consecutive = 0
                    if recovery:
                        cwnd, recovery = ssthresh, False
                    elif cwnd < ssthresh:
                        cwnd += MSS
                    else:
                        cwnd += MSS * MSS / cwnd
                    deadline = time.monotonic() + self.rtt.rto if base < nxt else None
                    record()
                    if DASHBOARD_ENABLED and gbn:
                        print(f"\r[DASHBOARD] cwnd={cwnd/MSS:.2f} MSS | ssthresh={ssthresh/MSS:.2f} MSS | ACK={ack-1} | sent={self.sent} | retransmissions={self.rtx}", end="", flush=True)
                elif gbn and ack == base and base < nxt:
                    dups += 1
                    if recovery:
                        cwnd += MSS
                        record()
                    elif dups == 3:
                        ssthresh = max(int(cwnd) // 2, MSS)
                        if self.cc_algo == "tahoe":
                            cwnd, recovery = MSS, False
                        else:
                            cwnd, recovery = ssthresh + 3 * MSS, True
                        self.fast += 1
                        print(f"[FAST_RTX] 3 dup ACKs for Seq #{base} -> [RETRANSMIT] Seq #{base} "
                              f"(ssthresh={ssthresh}, cwnd={int(cwnd)})")
                        transmit(base)
                        deadline = time.monotonic() + self.rtt.rto
                        record()
                    if DASHBOARD_ENABLED and gbn:
                        print(f"\r[DASHBOARD] cwnd={cwnd/MSS:.2f} MSS | ssthresh={ssthresh/MSS:.2f} MSS | dupACK={dups} | sent={self.sent} | retransmissions={self.rtx}", end="", flush=True)

            if deadline is not None and time.monotonic() >= deadline:
                self.timeouts += 1
                consecutive += 1
                if consecutive > MAX_TIMEOUTS:
                    raise ConnectionFailed
                rto_ms = self.rtt.rto * 1000
                self.rtt.backoff()
                if gbn:
                    record()
                    ssthresh = max(int(cwnd) // 2, MSS)
                    cwnd, recovery, dups = MSS, False, 0
                    print(f"[TIMEOUT] Seq #{base} (RTO = {rto_ms:.1f} ms) -> [RETRANSMIT] "
                          f"Window Seq #{base}..#{nxt - 1} (cwnd reset to 1 MSS)")
                    record()
                else:
                    print(f"[TIMEOUT] Seq #{base} (RTO = {rto_ms:.1f} ms) -> [RETRANSMIT] Seq #{base}")
                for n in range(base, nxt):
                    transmit(n)
                deadline = time.monotonic() + self.rtt.rto

    def get_report(self):
        end = json.dumps({"type": "end"}).encode()
        pkt = self.request(pack(self.isn + len(self.chunks) + 1, 0, META, end),
                           lambda p: p[2] == META | ACK and p[4], "END")
        return json.loads(pkt[4])

    def close(self):
        fin_seq = (self.isn + len(self.chunks) + 1) & 0xFFFFFFFF
        fin = pack(fin_seq, self.peer_isn + 1, FIN)
        self.request(fin, lambda p: p[2] == FIN, "FIN")
        last = pack(fin_seq + 1, self.peer_isn + 2, ACK)
        self.channel.send(last, SERVER)
        end = time.monotonic() + max(2 * self.rtt.rto, 2 * self.delay_ms / 1000 + 0.05)
        while time.monotonic() < end:                     # TIME_WAIT
            pkt = self.recv(end - time.monotonic())
            if pkt and pkt[2] == FIN:
                self.channel.send(last, SERVER)
        self.channel.flush()
        if self.mode != "raw":
            print("[CONN] FIN -> ACK -> FIN -> ACK (TIME_WAIT -> CLOSED)")


def result(mode, status, file, packets="-", seconds="-", rates="- | Goodput: -",
           rtt="- | Final RTO: -", integrity="-"):
    print(f"Mode : {mode}\nStatus : {status}\nFile : {file}\nPackets Sent : {packets}\n"
          f"Completion Time : {seconds}\nThroughput : {rates}\nFinal EstRTT : {rtt}\n"
          f"Integrity : {integrity}")


def do_send(args):
    modes = {"raw": "raw", "gbn": "gbn", "stop_and_wait": "stop_and_wait", "wait_and_stop": "stop_and_wait"}
    try:
        name, mode = args[0], modes[args[1]]
        loss, corrupt, delay, reorder = map(float, args[2:])
        if not (0 <= loss <= 1 and 0 <= corrupt <= 1 and 0 <= reorder <= 1
                and 0 <= delay and math.isfinite(delay)):
            raise ValueError
        if not os.path.isfile(name):
            raise ValueError
        with open(name, "rb") as f:
            data = f.read()
    except (IndexError, KeyError, ValueError, OSError):
        result("-", "INVALID_INPUT", args[0] if args else "-")
        return None

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    channel = Channel(sock)
    channel.configure(loss, corrupt, delay, reorder)
    t = Transfer(sock, channel, name, data, mode, delay)
    status, integrity, report, start, elapsed = "OK", "-", None, None, None
    begin = time.monotonic()
    try:
        t.connect()
        start = time.monotonic()
        t.send_raw() if mode == "raw" else t.send_reliable()
        report = t.get_report()
        elapsed = time.monotonic() - start
        integrity = "MATCH" if report["sha256"] == hashlib.sha256(data).hexdigest() else "MISMATCH"
        t.close()
    except ConnectionFailed:
        if report is None:
            status = "CONNECTION_ERROR"
    finally:
        channel.configure()
    if elapsed is None:
        elapsed = time.monotonic() - (start or begin)
    rates = "- | Goodput: -"
    if report and elapsed > 0:
        rates = (f"{t.sent_bytes / 1024 / elapsed:.2f} KiB/s | "
                 f"Goodput: {report['size'] / 1024 / elapsed:.2f} KiB/s")
    rtt = "- | Final RTO: -"
    if t.rtt.est is not None:
        rtt = f"{t.rtt.est * 1000:.1f} ms | Final RTO: {t.rtt.rto * 1000:.1f} ms"
    result(mode, status, f"{os.path.basename(name)} ({len(data)} bytes)",
           f"{t.sent} (Retransmissions: {t.rtx}, FastRtx: {t.fast}, Timeouts: {t.timeouts})",
           f"{elapsed:.2f} s", rates, rtt, integrity)
    return t


def plot(history):
    if not history:
        print("No congestion data: run a gbn transfer first.")
        return
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        times = [h[0] for h in history]
        plt.figure(figsize=(12, 5))
        plt.step(times, [h[1] / MSS for h in history], where="post", label="cwnd")
        plt.step(times, [h[2] / MSS for h in history], "--", where="post", label="ssthresh")
        plt.xlabel("time (s)")
        plt.ylabel("MSS")
        plt.title("TCP Reno congestion control")
        plt.legend()
        plt.grid(alpha=0.3)
        plt.savefig("cwnd_plot.png", dpi=150)
        plt.close()
        print("Congestion control chart saved to cwnd_plot.png")
    except ImportError:
        print("matplotlib is not installed: pip install matplotlib")
    except OSError as e:
        print(f"Cannot save chart: {e}")


def compare_cc(args):
    if len(args) != 3:
        print("Usage: compare_cc <file> <loss> <delay_ms>")
        return
    filename, loss_s, delay_s = args
    try:
        loss, delay = float(loss_s), float(delay_s)
        if not (0 <= loss <= 1 and delay >= 0 and math.isfinite(delay)):
            raise ValueError
        if not os.path.isfile(filename):
            raise ValueError
    except (ValueError, OSError):
        print("Status : INVALID_INPUT")
        return
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    old_algo = os.environ.get("MINITCP_CC")
    results = {}
    try:
        for algo in ("reno", "tahoe"):
            os.environ["MINITCP_CC"] = algo
            print(f"\n[COMPARE] Running {algo.upper()}...")
            t = do_send([filename, "gbn", str(loss), "0", str(delay), "0"])
            if t:
                results[algo] = (t.history, t)
    finally:
        if old_algo is None:
            os.environ.pop("MINITCP_CC", None)
        else:
            os.environ["MINITCP_CC"] = old_algo
    if len(results) == 2:
        plt.figure(figsize=(10, 5))
        for algo, (hist, _) in results.items():
            if hist:
                plt.step([x[0] for x in hist], [x[1] / MSS for x in hist], where="post", label=algo.upper())
        plt.xlabel("time (s)"); plt.ylabel("cwnd (MSS)")
        plt.title("TCP Tahoe vs Reno congestion window")
        plt.grid(True, alpha=.3); plt.legend(); plt.tight_layout()
        plt.savefig("tahoe_vs_reno.png", dpi=150); plt.close()
        print("Comparison chart saved to tahoe_vs_reno.png")


def main():
    global DASHBOARD_ENABLED
    print("Mini-TCP Sender ready.")
    history = []
    while True:
        try:
            parts = input("Enter command: ").split()
            if not sys.stdin.isatty():
                print(" ".join(parts))
            if not parts:
                continue
            if parts[0] == "exit":
                break
            if parts[0] == "plot":
                plot(history)
            elif parts[0] == "send":
                t = do_send(parts[1:])
                if t:
                    history = t.history
                if DASHBOARD_ENABLED:
                    print()
            elif parts[0] == "compare_cc":
                compare_cc(parts[1:])
            elif parts[0] == "dashboard" and len(parts) == 2 and parts[1].lower() in ("on", "off"):
                DASHBOARD_ENABLED = parts[1].lower() == "on"
                print("Real-time terminal dashboard enabled." if DASHBOARD_ENABLED else "Dashboard disabled.")
            else:
                print("Commands: send <file> <mode> <loss> <corrupt> <delay_ms> <reorder> | plot | compare_cc <file> <loss> <delay_ms> | dashboard on/off | exit")
        except (EOFError, KeyboardInterrupt):
            print()
            break
    print("Bye.")


if __name__ == "__main__":
    main()
