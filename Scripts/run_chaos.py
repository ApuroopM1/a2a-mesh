# run_chaos.py  (Scripts/run_chaos.py)
# One-command chaos test. Starts the coordinator + mock services in-process,
# then runs the chaos testbed against them. No separate terminals needed.
#
#   py Scripts/run_chaos.py          # 50 workflows
#   py Scripts/run_chaos.py 200      # 200 workflows

# --- path bootstrap: add the project root so root-level modules import ---
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import threading, time
import uvicorn

def _run(app, port):
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="error")

def main():
    # coordinator (brings ledger + policy engine) lives in the SRC package
    import SRC.Application.execution_engine as coordinator
    from mock_services import inventory, billing, crm

    # start all servers in background threads
    for app, port in [(coordinator.app, 8100), (inventory, 8201),
                      (billing, 8202), (crm, 8203)]:
        threading.Thread(target=_run, args=(app, port), daemon=True).start()

    print("Starting coordinator + mock services...")
    time.sleep(3)   # let them come up

    import chaos_testbed
    n = sys.argv[1] if len(sys.argv) > 1 else "50"
    sys.argv = ["chaos_testbed.py", n]
    chaos_testbed.main()

if __name__ == "__main__":
    main()