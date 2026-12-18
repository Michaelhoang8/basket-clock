"""Save genuine Airflow run records/logs and a compact reproducibility summary."""
import base64
import ast
from datetime import datetime
import json
import os
from pathlib import Path
from urllib.parse import quote
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]


def main():
    base = os.environ.get("AIRFLOW_API_URL", "http://localhost:8080/api/v1")
    credentials = f'{os.environ.get("AIRFLOW_USER", "airflow")}:{os.environ.get("AIRFLOW_PASSWORD", "airflow")}'
    authorization = "Basic " + base64.b64encode(credentials.encode()).decode()

    def get(path):
        request = Request(base + path, headers={"Authorization": authorization, "Accept": "application/json"})
        with urlopen(request, timeout=30) as response:
            return json.load(response)

    evidence = ROOT / "evidence"
    evidence.mkdir(exist_ok=True)
    summaries = {}
    all_records = {}
    for dag_id, part in [("orders_incremental", "part2"), ("orders_train", "part3"), ("orders_cache", "part4")]:
        records = get(f"/dags/{dag_id}/dagRuns?order_by=-execution_date&limit=100")["dag_runs"]
        all_records[dag_id] = records
        logs = ROOT / part / "logs"
        logs.mkdir(exist_ok=True)
        selected = {}
        successful = [r for r in records if r["state"] == "success"]
        if dag_id == "orders_incremental":
            # Keep the latest no-op plus actual Spark runs; don't download dozens
            # of identical one-second scheduler polls.
            meaningful = [r for r in successful if
                          (datetime.fromisoformat(r["end_date"]) - datetime.fromisoformat(r["start_date"])).total_seconds() > 3]
            chosen = {r["dag_run_id"]: r for r in successful[:1] + meaningful}
            selected_runs = list(chosen.values())
        else:
            selected_runs = successful[:1]
        for run in reversed(selected_runs):
            if run["state"] != "success":
                continue
            run_id = run["dag_run_id"]
            data = get(f"/dags/{dag_id}/dagRuns/{quote(run_id, safe='')}/taskInstances/run_job/logs/1?full_content=true")
            content = data.get("content", "")
            # Airflow 2.10 can encode its [(hostname, text)] log chunks as a Python
            # literal inside the JSON content string. Parse data, never execute it.
            if content.startswith("[("):
                content = "\n".join(text for hostname, text in ast.literal_eval(content))
            events = []
            for line in content.splitlines():
                event_position = line.find('"event":')
                if event_position >= 0:
                    try:
                        start = line.rfind("{", 0, event_position)
                        events.append(json.JSONDecoder().raw_decode(line[start:])[0])
                    except json.JSONDecodeError:
                        continue
            for event in events:
                label = event["event"]
                if label == "incremental_complete":
                    label += "_days_" + "_".join(map(str, event["new_days"]))
                filename = label + ".log"
                (logs / filename).write_text(content, encoding="utf-8")
                selected[label] = {"run_id": run_id, "state": run["state"], "event": event,
                                   "log": f"{part}/logs/{filename}"}
        summaries[dag_id] = selected
    (evidence / "airflow_runs.json").write_text(json.dumps(all_records, indent=2) + "\n", encoding="utf-8")
    (evidence / "run_summary.json").write_text(json.dumps(summaries, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summaries, indent=2))


if __name__ == "__main__":
    main()
