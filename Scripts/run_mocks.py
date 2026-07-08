# run_mocks.py
# Starts the three mock services together on ports 8201/8202/8203.
# Run:  py run_mocks.py
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import uvicorn
import threading
from mock_services import inventory, billing, crm


def _run(app, port):
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    targets = [(inventory, 8201), (billing, 8202), (crm, 8203)]
    threads = [threading.Thread(target=_run, args=(a, p), daemon=True) for a, p in targets]
    for t in threads:
        t.start()
    print("Mock services running:")
    print("  inventory -> http://127.0.0.1:8201")
    print("  billing   -> http://127.0.0.1:8202")
    print("  crm       -> http://127.0.0.1:8203")
    print("Press Ctrl+C to stop.")
    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        print("\nStopping mock services.")