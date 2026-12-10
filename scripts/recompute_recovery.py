"""Recompute fault-recovery metrics of a finished suite from the files each run saved, then rebuild the suite summary.

Recovery is derived after the run from fault_timeline.json (kill/detect/restore events) and metrics.jsonl (the
sampler series), so a fix to the derivation does not require re-running the faults. Correctness verdicts and
semantics are kept from the original run.

Usage: PYTHONPATH=. python scripts/recompute_recovery.py results/suite_<tag> [--data data]
"""
import argparse
import json
from pathlib import Path

from finstream.harness import aggregate, write_summary
from finstream.monitor import recovery_report

FIELDS = ('detection_s', 'restore_s', 'catchup_s', 'total_recovery_s', 'reprocessed_source_records')


def recompute(run_dir):
    summary_path = run_dir/'summary.json'
    summary = json.loads(summary_path.read_text())
    if summary.get('fault', 'none') == 'none' or not (run_dir/'metrics.jsonl').exists():
        return summary, None
    timeline_path = run_dir/'fault_timeline.json'
    timeline = json.loads(timeline_path.read_text()) if timeline_path.exists() else []
    samples = [json.loads(line) for line in (run_dir/'metrics.jsonl').read_text().splitlines() if line.strip()]
    old_path = run_dir/'fault_report.json'
    old = json.loads(old_path.read_text()) if old_path.exists() else {}
    report = recovery_report(timeline, samples, summary.get('rate'))
    for key in ('logical_result_equals_oracle', 'semantics'):
        if key in old:
            report[key] = old[key]
    report['recomputed'] = {k: old.get(k) for k in FIELDS}   # previous values, for the record
    old_path.write_text(json.dumps(report, indent=2, default=str))
    before = {k: summary.get(k) for k in FIELDS}
    summary.update({k: report.get(k) for k in FIELDS})
    summary['fault_status'] = report.get('status')
    summary_path.write_text(json.dumps(summary, indent=2, default=str))
    return summary, before


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('suite')
    parser.add_argument('--data', default='data')
    args = parser.parse_args()
    suite = Path(args.suite)
    rows = []
    for path in sorted(suite.glob('*/summary.json')):
        summary, before = recompute(path.parent)
        rows.append(summary)
        if before is not None:
            print(f"{summary['run_id']}: total_recovery_s {before.get('total_recovery_s')} -> {summary.get('total_recovery_s')}")
    write_summary(suite, rows)
    aggregate(suite, rows, json.loads((Path(args.data)/'manifest.json').read_text()))


if __name__ == '__main__':
    main()
