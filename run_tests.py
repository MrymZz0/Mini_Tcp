import os, subprocess, sys, threading, time

py = [sys.executable, "-u"]
log, lock = [], threading.Lock()


def start(script, tag, env=None):
    p = subprocess.Popen(py + [script], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, text=True, bufsize=1,
                         env={**os.environ, "PYTHONIOENCODING": "utf-8", **(env or {})})
    def read():
        for line in p.stdout:
            with lock:
                log.append(tag + line.rstrip())
    threading.Thread(target=read, daemon=True).start()
    return p


def command(p, text, done):
    before = sum(done in l for l in log)
    p.stdin.write(text + "\n")
    p.stdin.flush()
    end = time.time() + 120
    while sum(done in l for l in log) <= before:
        if time.time() > end or p.poll() is not None:
            open("debug.log","w").write("\n".join(log))
            raise RuntimeError("test failed: " + text)
        time.sleep(0.05)
    time.sleep(0.3)


if not os.path.exists("sample.bin"):
    with open("sample.bin", "wb") as f:
        f.write(os.urandom(512000))

receiver = start("receiver.py", "    [R] ")
time.sleep(0.5)
sender = start("sender.py", "")
tests = [("T1", "raw 0.1 0 0 0"), ("T2", "gbn 0 0 0 0"), ("T3", "stop_and_wait 0.1 0 10 0"),
         ("T4", "stop_and_wait 0 0.1 10 0"), ("T5", "gbn 0.05 0 20 0"), ("T6", "gbn 0 0 10 0.1")]
for name, args in tests:
    log.append(f"===== {name} =====")
    command(sender, "send sample.bin " + args, "Integrity :")

log.append("===== T7, T8 (DROP_SEQ=100,512) =====")
sender.stdin.close()
sender.wait()
sender = start("sender.py", "", {"DROP_SEQ": "100,512"})
command(sender, "send sample.bin gbn 0 0 15 0", "Integrity :")
command(sender, "plot", "cwnd_plot.png")

log.append("===== T9 (receiver closed) =====")
receiver.kill()
receiver.wait()
command(sender, "send sample.bin gbn 0 0 0 0", "Integrity :")
log.append("===== T10 =====")
command(sender, "send missing.bin gbn 0 0 0 0", "Integrity :")
command(sender, "exit", "Bye.")

with open("results_test.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(log) + "\n")
