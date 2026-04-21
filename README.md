# traffic-control

`trafficcontrol` is a small Rust CLI for FIFO scheduling of local commands on a
shared machine. It is useful for benchmarking or running jobs that should only
start when a limited number of slots are free.

By default, queue state is grouped by `CUDA_VISIBLE_DEVICES`, so jobs targeting
different device sets do not block each other.

## Features

- FIFO queueing across local processes
- Configurable concurrent slots per resource bucket
- Runtime timeout after a job starts
- Optional proxy install mode for wrapping an existing executable

## Build

```bash
cargo build
cargo build --release
```

## Usage

Run a command through the scheduler:

```bash
cargo run -- --slots 1 -- python foo.py --arg bar
```

Run the release binary directly:

```bash
./target/release/trafficcontrol --slots 2 --timeout 3600 -- python bench.py
```

Use a different environment variable to define the queue bucket:

```bash
MY_RESOURCE=alpha ./target/release/trafficcontrol \
  --resource-env MY_RESOURCE \
  --slots 1 \
  -- python foo.py
```

Show CLI help:

```bash
cargo run -- --help
```

## Install

Install globally with the provided `Makefile`:

```bash
make install
```

Install under a custom prefix:

```bash
make install PREFIX="$HOME/.local"
```

## Proxy Mode

You can install a wrapper around an existing executable:

```bash
trafficcontrol install-proxy /path/to/venv/bin/python
TRAFFIC_CONTROL_ENABLED=1 /path/to/venv/bin/python train.py
```

When `TRAFFIC_CONTROL_ENABLED` is not set to `1`, the wrapped program runs
normally without entering the queue.

## Defaults

- State directory: `/tmp/trafficcontrol`
- Resource grouping variable: `CUDA_VISIBLE_DEVICES`
- Runtime timeout after slot admission: `90` seconds

The child process also receives these environment variables:

- `TRAFFICCONTROL_SLOT`
- `TRAFFICCONTROL_JOB_ID`
- `TRAFFICCONTROL_STATE_DIR`
- `TRAFFICCONTROL_ACTIVE`
