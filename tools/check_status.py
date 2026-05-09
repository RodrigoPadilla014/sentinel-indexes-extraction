# -*- coding: utf-8 -*-
"""
check_status.py — Check status of submitted Batch jobs.

Reads one or more job ID JSON files (produced by submit_*.py), queries
AWS Batch in batches of 100, and prints a summary table.

Usage:
    python check_status.py job_ids_s1_*.json
    python check_status.py job_ids_s1_*.json job_ids_s2_*.json
    python check_status.py job_ids_s1_*.json --failed
    python check_status.py job_ids_s1_*.json --resubmit-failed
"""

import argparse
import boto3
import json
import sys
from datetime import datetime
from pathlib import Path

REGION = "us-east-1"
STATES = ['SUBMITTED', 'PENDING', 'RUNNABLE', 'STARTING', 'RUNNING', 'SUCCEEDED', 'FAILED']

S3_BUCKET      = "ndvi-extraction"
GEE_KEY_S3_URI = f"s3://{S3_BUCKET}/keys/gee_key.json"
JOB_QUEUE      = "ndvi-extraction-queue"
JOB_DEF_RADAR  = "ndvi-extraction-radar"
JOB_DEF_VEG    = "ndvi-extraction-vegetation"


def load_jobs(paths):
    jobs = []
    for p in paths:
        with open(p) as f:
            data = json.load(f)
        jobs.extend(data)
    return jobs


def describe_all(batch, job_ids):
    results = {}
    for i in range(0, len(job_ids), 100):
        chunk = job_ids[i:i+100]
        resp  = batch.describe_jobs(jobs=chunk)
        for job in resp['jobs']:
            results[job['jobId']] = job
    return results


def resubmit_job(batch, job):
    """Parse job name and resubmit with correct parameters."""
    name = job.get('job_name', '')

    # S1: s1-{campaign}-chunk-{offset:06d}
    if name.startswith('s1-') and 'chunk' in name:
        parts    = name.split('-chunk-')
        campaign = parts[0][3:]           # "2024-2025"
        offset   = int(parts[1][:6])
        year_folder = campaign.split('-')[1]  # "2025"

        new_name = f"s1-{campaign}-chunk-{offset:06d}-retry"
        resp = batch.submit_job(
            jobName=new_name,
            jobQueue=JOB_QUEUE,
            jobDefinition=JOB_DEF_RADAR,
            containerOverrides={'environment': [
                {'name': 'S3_BUCKET',      'value': S3_BUCKET},
                {'name': 'SHP_PATH',       'value': f"s3://{S3_BUCKET}/shapefiles/BUFFER/{year_folder}/{campaign}.shp"},
                {'name': 'S3_PREFIX',      'value': 'output/sentinel1'},
                {'name': 'GEE_KEY_S3_URI', 'value': GEE_KEY_S3_URI},
                {'name': 'LOT_OFFSET',     'value': str(offset)},
                {'name': 'LOT_LIMIT',      'value': '100'},
                {'name': 'START_DATE',     'value': f"{campaign.split('-')[0]}-11-01"},
                {'name': 'END_DATE',       'value': f"{campaign.split('-')[1]}-11-01"},
            ]}
        )
        return {'job_id': resp['jobId'], 'job_name': new_name,
                'campaign': campaign, 'offset': offset}

    # S2: s2-{campaign}-{YYYYMMDD}-{vi|ndvi}
    if name.startswith('s2-'):
        parts       = name.split('-')
        campaign    = f"{parts[1]}-{parts[2]}"   # "2024-2025"
        date_tag    = parts[3]                     # "20241102"
        script_type = parts[4]                     # "vi" or "ndvi"
        year_folder = campaign.split('-')[1]
        date_str    = f"{date_tag[:4]}-{date_tag[4:6]}-{date_tag[6:]}"
        s3_prefix   = f"output/sentinel2/{script_type}"

        new_name = f"s2-{campaign}-{date_tag}-{script_type}-retry"
        resp = batch.submit_job(
            jobName=new_name,
            jobQueue=JOB_QUEUE,
            jobDefinition=JOB_DEF_VEG,
            containerOverrides={'environment': [
                {'name': 'SCRIPT_TYPE', 'value': script_type},
                {'name': 'S3_BUCKET',   'value': S3_BUCKET},
                {'name': 'SHP_PATH',    'value': f"s3://{S3_BUCKET}/shapefiles/BUFFER/{year_folder}/{campaign}.shp"},
                {'name': 'TARGET_DATE', 'value': date_str},
                {'name': 'S3_PREFIX',   'value': s3_prefix},
            ]}
        )
        return {'job_id': resp['jobId'], 'job_name': new_name,
                'campaign': campaign, 'date': date_str, 'type': script_type}

    print(f"  Could not parse job name for resubmission: {name}")
    return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('files',             nargs='+',         help='job_ids_*.json files to check')
    parser.add_argument('--failed',          action='store_true', help='Print names of failed jobs')
    parser.add_argument('--resubmit-failed', action='store_true', help='Resubmit all failed jobs automatically')
    args = parser.parse_args()

    paths = [Path(p) for p in args.files]
    for p in paths:
        if not p.exists():
            print(f"File not found: {p}", file=sys.stderr)
            sys.exit(1)

    jobs  = load_jobs(paths)
    total = len(jobs)
    print(f"Loaded {total} job(s) from {len(paths)} file(s)\n")

    if total == 0:
        return

    batch   = boto3.client('batch', region_name=REGION)
    job_ids = [j['job_id'] for j in jobs if 'job_id' in j]
    details = describe_all(batch, job_ids)

    counts       = {s: 0 for s in STATES}
    failed_jobs  = []

    for job in jobs:
        jid = job.get('job_id')
        if not jid or jid not in details:
            counts['SUBMITTED'] += 1
            continue
        status = details[jid]['status']
        counts[status] = counts.get(status, 0) + 1
        if status == 'FAILED':
            failed_jobs.append(job)

    print(f"{'Status':<12} {'Count':>6}  {'Bar'}")
    print("-" * 40)
    for state in STATES:
        n   = counts[state]
        pct = n / total * 100 if total else 0
        bar = '#' * int(pct / 2)
        print(f"{state:<12} {n:>6}  {bar}  ({pct:.0f}%)")

    print(f"\n{'-'*40}")
    done      = counts['SUCCEEDED'] + counts['FAILED']
    in_flight = counts['STARTING'] + counts['RUNNING']
    print(f"Complete: {done}/{total}  |  Running: {in_flight}  |  Failed: {counts['FAILED']}")

    if args.failed and failed_jobs:
        print(f"\nFailed jobs ({len(failed_jobs)}):")
        for job in failed_jobs:
            print(f"  {job.get('job_name', job.get('job_id'))}")

    if args.resubmit_failed and failed_jobs:
        print(f"\nResubmitting {len(failed_jobs)} failed job(s)...")
        resubmitted = []
        for job in failed_jobs:
            result = resubmit_job(batch, job)
            if result:
                resubmitted.append(result)
                print(f"  Submitted: {result['job_name']}  [{result['job_id']}]")

        if resubmitted:
            log_path = Path(paths[0]).parent / f"job_ids_retry_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
            with open(log_path, 'w') as f:
                json.dump(resubmitted, f, indent=2)
            print(f"\nRetry job IDs saved -> {log_path}")


if __name__ == '__main__':
    main()
