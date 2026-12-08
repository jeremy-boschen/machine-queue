"""Reference job: useful JSONL progress, explicit artifacts, finite lifetime."""
import argparse
import json
from pathlib import Path
import time

p = argparse.ArgumentParser()
p.add_argument("--seconds", type=int, default=5)
p.add_argument("--output", default="data/demo-result.txt")
args = p.parse_args()
for n in range(args.seconds):
    print(json.dumps({"mq": "progress", "message": f"Processing item {n+1} of {args.seconds}", "current": n+1, "total": args.seconds}), flush=True)
    time.sleep(1)
path = Path(args.output)
path.parent.mkdir(parents=True, exist_ok=True)
path.write_text("Machine Queue completed this job.\n")
print(json.dumps({"mq": "artifact", "path": str(path.resolve()), "label": "Demo output"}), flush=True)
print(json.dumps({"mq": "progress", "message": "Complete", "current": args.seconds, "total": args.seconds}), flush=True)
