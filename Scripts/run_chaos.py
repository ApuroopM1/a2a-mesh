# run_chaos.py  (Scripts/run_chaos.py)
# One-command chaos test. Starts the coordinator + mock services in-process,
# then runs the chaos testbed against them. No separate terminals needed.
#
#   py Scripts/run_chaos.py          # 50 workflows
#   py Scripts/run_chaos.py 200      # 200 workflows

# --- path bootstrap: add the project root so root-level modules import ---
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import socket
import threading
import time
import uvicorn

# One place to name the ports, used by pre-check, readiness poll, and startup.
PORTS = {
    "coordinator": 8100,
    "inventory":   8201,
    "billing":     8202,
    "crm":         8203,
}


def _port_in_use(port: int) -> bool:
    """True if something is already listening on the port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def _preflight() -> None:
    """(1) PORT PRE-CHECK. Fail fast with one clear message instead of four
    cryptic bind errors when a previous run is still holding the ports."""
    busy = [f"{name} ({port})" for name, port in PORTS.items() if _port_in_use(port)]
    if busy:
        print("ERROR: these ports are already in use:")
        for b in busy:
            print(f"   - {b}")
        print("\nA previous run is probably still alive. Free the ports and retry:")
        print("   taskkill /IM python.exe /F")
        sys.exit(1)


def _wait_ready(timeout: float = 15.0) -> None:
    """(2) READINESS POLL. Replaces the fixed time.sleep(3). Poll each port
    until it accepts connections, then proceed — fast on a good run, and a
    clear error (not a hang) if a service never comes up."""
    deadline = time.time() + timeout
    pending = dict(PORTS)
    while pending and time.time() < deadline:
        for name, port in list(pending.items()):
            if _port_in_use(port):
                del pending[name]
        if pending:
            time.sleep(0.1)
    if pending:
        names = ", ".join(f"{n} ({p})" for n, p in pending.items())
        print(f"ERROR: services never came up within {timeout:.0f}s: {names}")
        sys.exit(1)


def _make_server(app, port) -> uvicorn.Server:
    """Build a uvicorn Server we can hold a handle to, so we can signal it to
    stop during teardown (uvicorn.run() gives no such handle)."""
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    return uvicorn.Server(config)


def main():
    _preflight()

    # coordinator (brings ledger + policy engine) lives in the SRC package
    import SRC.Application.execution_engine as coordinator
    from mock_services import inventory, billing, crm

    servers = [
        _make_server(coordinator.app, PORTS["coordinator"]),
        _make_server(inventory,       PORTS["inventory"]),
        _make_server(billing,         PORTS["billing"]),
        _make_server(crm,             PORTS["crm"]),
    ]
    for srv in servers:
        threading.Thread(target=srv.run, daemon=True).start()

    print("Starting coordinator + mock services...")
    try:
        _wait_ready()
        print("All services up. Running chaos testbed...\n")

        import chaos_testbed
        n = sys.argv[1] if len(sys.argv) > 1 else "50"
        sys.argv = ["chaos_testbed.py", n]
        chaos_testbed.main()
    finally:
        # (3) GUARANTEED TEARDOWN. Signal every server to stop even if the
        # testbed crashes or you Ctrl+C — so the next run starts on clean ports.
        for srv in servers:
            srv.should_exit = True
        time.sleep(0.3)


if __name__ == "__main__":
    main()