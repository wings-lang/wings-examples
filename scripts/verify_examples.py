import json
from pathlib import Path
import tempfile

import aot_support as aot
import verify_agent
import verify_gateway
import verify_rooms


def verify_packages(compiler):
    snapshot = {"live_actors": 5, "queued_messages": 2, "failed_messages": 0, "rejected_messages": 1, "time_ms": -1}
    requests = [("/summary", snapshot), ("/log", snapshot), ("/summary", {})]
    messages = "".join(json.dumps({"message": "report", "args": [path, json.dumps(data)]}) + "\n"
                       for path, data in requests)
    result = aot.command([compiler, "run", aot.ROOT / "examples/packages", "--frozen"], messages)
    replies = [json.loads(json.loads(line)["reply"]["string"]) for line in result.stdout.splitlines()]
    summary = "actors=5 queued=2 failed=0 rejected=1"
    if replies != [{"status": 200, "data": summary},
                   {"level": "info", "time_ms": -1, "message": summary, "fields": {"utc_year": 1969}},
                   {"status": 422, "data": None}]:
        raise ValueError(f"unexpected frozen package replies: {replies}")


if __name__ == "__main__":
    verify_packages(aot.COMPILER)
    with tempfile.TemporaryDirectory(prefix="wings-examples-") as temporary:
        parent = Path(temporary)
        verify_rooms.verify(aot.COMPILER, aot.VM, parent / "rooms")
        verify_agent.verify(aot.COMPILER, aot.VM, parent / "agent")
        verify_gateway.verify(aot.VM, parent)
    print("Wings examples passed")
