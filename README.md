# Mini-TCP — A Reliable Transport Protocol over UDP

A lightweight implementation of TCP-inspired transport mechanisms built on top of UDP using Python. This project explores reliable data transfer, connection management, retransmission strategies, packet loss simulation, and congestion control concepts.

## Overview

UDP provides a simple, connectionless communication mechanism, but it does not guarantee packet delivery, ordering, or integrity. Mini-TCP demonstrates how some of these reliability mechanisms can be implemented at the application layer.

The project implements a custom transport protocol with multiple transmission modes, configurable network impairments, and transfer statistics to help analyze protocol behavior under different conditions.

## Features

- **Multiple Transmission Modes**
  - `raw` — Basic transmission without reliable retransmission.
  - `stop_and_wait` — Reliable transfer using acknowledgments and retransmissions.
  - `gbn` — Go-Back-N sliding-window transmission.

- **Connection Management**
  - Connection establishment using a handshake.
  - Connection termination using FIN/ACK exchanges.
  - Connection failure detection through timeouts.

- **Network Simulation**
  - Configurable packet loss.
  - Packet corruption simulation.
  - Artificial network delays.
  - Packet reordering simulation.

- **Reliability Mechanisms**
  - Acknowledgment-based delivery.
  - Timeout-based retransmission.
  - Fast retransmission and recovery mechanisms where supported.
  - Integrity verification of received files.

- **Performance Monitoring**
  - Packet and retransmission counters.
  - Transfer completion time.
  - Throughput and goodput measurements.
  - RTT and retransmission timeout (RTO) estimation.
  - Congestion-window visualization.

- **Testing**
  - Automated test runner.
  - Tests for successful transfers, packet loss, corruption, reordering, connection failures, and invalid input.

## Project Structure

```text
mini_tcp/
├── sender.py          # Sender and interactive command interface
├── receiver.py        # Receiver and incoming packet handling
├── protocol.py        # Protocol definitions and core logic
├── run_tests.py       # Automated test runner
├── README.md          # Project documentation
└── sample.bin         # Sample file for transfer experiments
```

*The file structure above describes the main project files. Additional files may be present depending on the project version.*

## Requirements

- Python 3.10 or later
- Two terminal sessions for running the sender and receiver
- A local UDP port available for communication

No external Python packages are required if the implementation uses only the Python standard library.

## Getting Started

### 1. Clone the Repository

```bash
git clone https://github.com/YOUR_USERNAME/mini-tcp.git
cd Mini-Tcp
```

Replace `YOUR_USERNAME` with your GitHub username and adjust the repository URL if you chose a different name.

### 2. Start the Receiver

Open the first terminal and run:

```bash
python receiver.py
```

Keep the receiver running while you perform transfers.

### 3. Start the Sender

Open a second terminal in the project directory:

```bash
python sender.py
```

The sender provides an interactive command interface for initiating file transfers and running experiments.

## Usage

The general transfer command is:

```text
send <file> <mode> <loss> <corrupt> <delay_ms> <reorder>
```

| Parameter | Description |
|---|---|
| `file` | Path to the file to transfer |
| `mode` | `raw`, `stop_and_wait`, or `gbn` |
| `loss` | Simulated packet-loss probability |
| `corrupt` | Simulated packet-corruption probability |
| `delay_ms` | Artificial delay in milliseconds |
| `reorder` | Packet-reordering configuration or probability, as implemented |

### Example Commands

**Basic transmission**

```text
send sample.bin raw 0 0 0 0
```

**Reliable transfer using Stop-and-Wait**

```text
send sample.bin stop_and_wait 0.1 0 0 0
```

**Go-Back-N with simulated packet loss**

```text
send sample.bin gbn 0.1 0 0 0
```

**Go-Back-N with delay**

```text
send sample.bin gbn 0 0 50 0
```

The examples assume the command arguments follow the interface implemented by the project. Loss and corruption values are shown as probabilities; use the format expected by the code.

## Running the Tests

Run the automated test suite from the project directory:

```bash
python run_tests.py
```

The test runner exercises multiple transfer scenarios, including:

- Basic transfer behavior.
- Reliable transfer without packet loss.
- Recovery from packet loss.
- Corrupted-packet detection and retransmission.
- Handling of reordered packets.
- Recovery from selected packet drops.
- Connection failure when the receiver is unavailable.
- Invalid input, such as a missing source file.

Make sure the required UDP port is available before running the tests. Some tests may start or stop receiver processes automatically.

### Testing Specific Packet Loss

In PowerShell, you can configure selected sequence numbers to be dropped when supported by the implementation:

```powershell
$env:DROP_SEQ="100,512"
python sender.py
```

Then issue a transfer command using a reliable mode, such as:

```text
send sample.bin gbn 0 0 0 0
```

This can help investigate retransmission behavior and recovery after packet loss.

## Performance Visualization

After a transfer, use the following command if supported by the sender interface:

```text
plot
```

The program generates a congestion-control plot, saved as:

```text
cwnd_plot.png
```

Use this visualization to inspect changes in the congestion window during a transfer.

## Output and Integrity Verification

After a successful transfer, the receiver saves the incoming file using the `recv_` filename prefix.

For example:

```text
sample.bin
recv_sample.bin
```

The sender reports transfer statistics such as:

- Transmission mode and status.
- Number of packets sent and retransmissions.
- Transfer duration.
- Throughput and goodput.
- Estimated RTT and RTO.
- File integrity result.

An integrity result of `MATCH` indicates that the received file matches the original according to the implementation's verification method.

In `raw` mode, packet loss may result in an incomplete or corrupted output because retransmission is not provided. Always check the integrity result rather than relying on the transfer status alone.

## Learning Objectives

This project provides practical experience with:

- UDP socket programming in Python.
- Transport-layer reliability concepts.
- Stop-and-Wait and Go-Back-N ARQ protocols.
- Sequence numbers and acknowledgments.
- Retransmission timers and RTT estimation.
- Packet loss, corruption, delay, and reordering.
- Throughput and goodput analysis.
- Automated protocol testing and debugging.

## Limitations

Mini-TCP is an educational implementation inspired by selected TCP mechanisms.

