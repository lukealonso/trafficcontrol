# traffic-control

`trafficcontrol` is a small Rust FIFO scheduler for wrapping benchmark commands
on a shared machine.

Build a release binary:

```bash
cargo build --release
./target/release/trafficcontrol --slots 1 -- python foo.py --arg bar
```

Usage:

```bash
cargo run -- --slots 1 -- python foo.py --arg bar
```

By default, child runtime is capped at 90 seconds after slot admission.
By default, queue contention is scoped by the current value of `CUDA_VISIBLE_DEVICES`.

Runtime timeout after slot admission:

```bash
./target/release/trafficcontrol --slots 1 --timeout 3600 -- python foo.py --arg bar
```

Use a different environment variable to define the resource bucket:

```bash
MY_RESOURCE=alpha ./target/release/trafficcontrol --resource-env MY_RESOURCE --slots 1 -- python foo.py
```

Install a proxy wrapper for a program:

```bash
cargo run -- install-proxy /path/to/venv/bin/python
TRAFFIC_CONTROL_ENABLED=1 /path/to/venv/bin/python train.py
```

Install globally:

```bash
sudo make install
trafficcontrol --slots 1 -- python foo.py --arg bar
```

If you want a different prefix, override `PREFIX`:

```bash
make install PREFIX="$HOME/.local"
```

Remote SSH usage:

```bash
ssh dgx 'cd /path/to/repo && ./trafficcontrol --slots 1 -- python foo.py'
```

Behavior:

- every invocation joins a shared queue in `/tmp/trafficcontrol` by default
- queue state is namespaced by a hashed resource key derived from `--resource-env` and that variable's current value
- by default, `--resource-env` is `CUDA_VISIBLE_DEVICES`; an unset or empty value is still valid and gets its own bucket
- jobs with different resource values do not wait on each other, even under the same `--state-dir`
- queue admission is FIFO and fair
- with `--slots N`, only the first `N` waiting jobs may start when slots are free
- while waiting in the queue, `trafficcontrol` prints a status message to `stderr` every 30 seconds
- `--timeout SECONDS` only applies after the child starts running; queue wait time does not count
- if `--timeout` is omitted, the default child runtime limit is 90 seconds
- `install-proxy` renames the target program to `*.trafficcontrol-real` and installs a wrapper in its place
- the proxy only routes through `trafficcontrol` when `TRAFFIC_CONTROL_ENABLED=1`; otherwise it executes the original program directly
- re-entered invocations bypass queueing entirely once a command is already running under `trafficcontrol`
- timed out children are sent `SIGTERM`, then `SIGKILL` after a short grace period if needed
- timed out wrappers exit with code `124` and record the job as `timed_out`
- crashed wrappers are reaped with PID-based stale slot detection

Exposed environment variables to the child command:

- `TRAFFICCONTROL_SLOT`
- `TRAFFICCONTROL_JOB_ID`
- `TRAFFICCONTROL_STATE_DIR`
- `TRAFFICCONTROL_ACTIVE`
