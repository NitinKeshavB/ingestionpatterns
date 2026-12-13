#!/usr/bin/env python
"""
AIF Azure Blob transfer entry point (push | pull, driven by the YAML config's `direction`).
Logic lives in src/blob_transfer.py; this file only parses arguments and runs it.

Submitted as a Spark action in Oozie with --jars azure-blob-uber-1.0.0.jar in spark-opts.

Usage (local test):
    spark-submit --jars azure-blob-uber-1.0.0.jar \\
        --py-files src.zip \\
        aif_run.py \\
        --conf_file adobe_campaign_push.yaml \\
        --date_partition 20260827
"""
import argparse
import csv
import sys

import yaml

sys.path.append("src.zip")
from src.create_spark_session import create_spark_session
from src.blob_client import AzureBlobClient, _load_jceks_credential
from src.blob_transfer import (log_info, log_error, _ts, hdfs_rm, write_audit,
                               write_audit_batch, run_push, run_pull, run_push_feed, run_pull_feed,
                               _finalize_feeds)

PUSH_REQUIRED_KEYS = ('stream_block_mb', 'max_stream_blocks', 'sync_copy_max_mb',
                      'async_copy_poll_seconds', 'async_copy_timeout_mins')


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AIF Blob Transfer Utility")
    parser.add_argument('--conf_file',      required=True,
                        help='Push or pull YAML config (local path after Oozie file distribution)')
    parser.add_argument('--date_partition', required=True,
                        help='Date partition in yyyyMMdd format (matches file_export timestamp_format)')
    parser.add_argument('--env', default=None,
                        help='Environment [DEV, QA, UAT, PROD] — framework consistency / audit')
    parser.add_argument('--mode', default=None,
                        help='Accepted for Oozie compatibility; ignored -- the Spark master '
                             'comes from spark-submit (see create_spark_session)')
    parser.add_argument('--input_feed', default=None,
                        help='Multi-feed CSV registry (push or pull, selected by --conf_file\'s '
                             '`direction`), used together with --conf_file, which supplies shared '
                             'connection settings for every row')
    args = parser.parse_args()

    if not (len(args.date_partition) == 8 and args.date_partition.isdigit()):
        sys.exit("Error: --date_partition must be yyyyMMdd (8 digits), got '{}'".format(args.date_partition))

    with open(args.conf_file, 'r') as fh:
        cfg = yaml.safe_load(fh)

    direction = cfg.get('direction', 'push').lower()
    partner   = cfg.get('partner', 'unknown')
    env       = (args.env or cfg.get('env', '')).upper()

    if direction == 'push':
        missing = [k for k in PUSH_REQUIRED_KEYS if cfg.get(k) is None]
        if missing:
            sys.exit("Error: push config {} is missing required key(s): {}".format(
                args.conf_file, ", ".join(missing)))

    def _cfg_int(key):
        return int(cfg[key]) if cfg.get(key) is not None else None

    (sc, spark) = create_spark_session("AIF_BLOB_{}_{}".format(partner.upper(), direction.upper())).get_sc_hc()

    client = AzureBlobClient(
        sc                      = sc,
        account_name            = cfg['azure_account_name'],
        tenant_id               = cfg['tenant_id'],
        client_id               = cfg['client_id'],
        jceks_path              = cfg['jceks_path'],
        alias_client_secret     = cfg['jceks_alias_client_secret'],
        datahub_url             = cfg.get('datahub_url'),
        sync_copy_max_mb        = _cfg_int('sync_copy_max_mb'),
        async_copy_poll_seconds = _cfg_int('async_copy_poll_seconds'),
        async_copy_timeout_mins = _cfg_int('async_copy_timeout_mins'),
        max_stream_blocks       = _cfg_int('max_stream_blocks')
    )

    if cfg.get('jceks_alias_pgp_passphrase'):
        cfg['pgp_passphrase'] = _load_jceks_credential(
            sc, cfg.get('jceks_path_pgp_passphrase', cfg['jceks_path']),
            cfg['jceks_alias_pgp_passphrase'], cfg.get('datahub_url'))

    log_info("Partner: {}  Direction: {}  Env: {}  Date: {}".format(
        partner, direction, env or 'NA', args.date_partition))

    if args.input_feed:
        exit_code  = 0
        summaries  = []
        start_time = _ts()
        try:
            with open(args.input_feed, 'r', newline='') as fh:
                feed_rows = list(csv.DictReader(fh))
            log_info("Loaded {} feed row(s) from {}".format(len(feed_rows), args.input_feed))

            if direction == 'push':
                summaries = [run_push_feed(cfg, feed, args.date_partition, client) for feed in feed_rows]
            else:
                summaries = [run_pull_feed(cfg, feed, args.date_partition, client) for feed in feed_rows]

            for s in summaries:
                log_info("Feed [{}]: status={} control={} expected={} actual={} count_status={}".format(
                    s['feed_name'], s['status'], s['control_status'], s['expected_file_count'],
                    s['actual_file_count'], s['count_status']))

            statuses = [s['status'] for s in summaries]
            if any(st == 'ERROR' for st in statuses):
                exit_code = 1
            elif any(st == 'PARTIAL_FAIL' for st in statuses):
                exit_code = 3
            elif any(st == 'COUNT_MISMATCH' for st in statuses):
                exit_code = 4
            elif direction == 'push':
                _finalize_feeds(cfg, client, env, feed_rows, summaries, args.date_partition)
                if str(cfg.get('delete_source_after_push', 'false')).lower() in ('true', 'yes'):
                    fs_url = cfg.get('datahub_url')
                    for s in summaries:
                        for src in s.get('pushed_sources', []):
                            hdfs_rm(src, fs_url)
                            log_info("Removed source after push: {}".format(src))
        except Exception as exc:
            log_error("Run failed: {}".format(exc))
            exit_code = 1
        finally:
            write_audit_batch(cfg, direction, env, args.date_partition, sc.applicationId, partner,
                              summaries, start_time, _ts())
            spark.stop()

        if exit_code != 0:
            sys.exit(exit_code)

    else:
        audit = {'app_id': sc.applicationId, 'partner': partner, 'direction': direction,
                 'env': env, 'date_partition': args.date_partition, 'start_time': _ts(),
                 'end_time': '', 'files_total': 0, 'files_ok': 0, 'files_failed': 0,
                 'status': 'STARTED'}
        exit_code = 0
        try:
            if direction == 'push':
                summary = run_push(cfg, args.date_partition, client)
            elif direction == 'pull':
                summary = run_pull(cfg, args.date_partition, client)
            else:
                log_error("Unknown direction '{}' in config".format(direction))
                audit['status'] = 'BAD_DIRECTION'
                summary = None

            if summary is None:
                exit_code = 1
            else:
                audit.update({k: summary[k] for k in
                              ('files_total', 'files_ok', 'files_failed', 'status')})
                if summary['status'] == 'PARTIAL_FAIL':
                    exit_code = 3
                elif summary['status'] == 'NO_FILES':
                    exit_code = 0 if direction == 'pull' else 3
        except Exception as exc:
            log_error("Run failed: {}".format(exc))
            audit['status'] = 'ERROR'
            exit_code = 1
        finally:
            audit['end_time'] = _ts()
            write_audit(cfg, audit)
            spark.stop()

        if exit_code != 0:
            sys.exit(exit_code)
