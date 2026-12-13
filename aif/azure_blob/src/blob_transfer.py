#!/usr/bin/env python
"""
Blob transfer logic for the azure_blob module (push and pull). Entry point is aif_run.py.

Push flow:  HDFS source -> PGP encrypt (streamed) -> blob staging/{date}/ -> onem_feed/ -> trigger file
Pull flow:  blob inbound/{date}/ -> optional PGP decrypt -> HDFS landing/{date}/

Uses the azure-blob-uber JAR via sc._jvm (Py4J) through src.blob_client -- no Azure Python SDK.
"""
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from datetime import datetime

from src.pgp_handler import (encrypt_process, decrypt_file,
                             looks_like_pgp_payload, unwrap_base64_payload)
from src.control_file_resolver import (get_data_blobs, get_control_blobs, filter_by_suffix,
                                       filter_by_date, select_feed_files, resolve_expected_count,
                                       validate_count)




def _ts():
    return datetime.now().strftime('%Y-%m-%d %H:%M:%S')

def log_info(msg):
    print("[{}] INFO: {}".format(_ts(), msg))

def log_warn(msg):
    print("[{}] WARN: {}".format(_ts(), msg))

def log_error(msg):
    print("[{}] ERROR: {}".format(_ts(), msg), file=sys.stderr)



def _hdfs_cmd(*args, fs_url=None):
    cmd = ['hdfs', 'dfs']
    if fs_url:
        cmd += ['-fs', fs_url]
    cmd += list(args)
    return cmd


def hdfs_ls(hdfs_path, fs_url=None):
    """Return list of full HDFS paths for data files (excludes _SUCCESS, .* etc.)."""
    proc = subprocess.Popen(
        _hdfs_cmd('-ls', hdfs_path, fs_url=fs_url),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    stdout, _ = proc.communicate()
    files = []
    for line in stdout.decode('utf-8', errors='replace').splitlines():
        parts = line.split()
        if len(parts) >= 8 and parts[0].startswith('-'):
            fname = os.path.basename(parts[-1])
            if not fname.startswith('_') and not fname.startswith('.'):
                files.append(parts[-1])
    return files


def hdfs_size(hdfs_path, fs_url=None):
    """Size in bytes of an HDFS file, or None when it cannot be determined."""
    proc = subprocess.Popen(
        _hdfs_cmd('-stat', '%b', hdfs_path, fs_url=fs_url),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    stdout, _ = proc.communicate()
    try:
        return int(stdout.decode('utf-8', errors='replace').strip()) if proc.returncode == 0 else None
    except ValueError:
        return None


def hdfs_put(local_path, hdfs_path, fs_url=None):
    proc = subprocess.Popen(
        _hdfs_cmd('-put', '-f', local_path, hdfs_path, fs_url=fs_url),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    _, stderr = proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError("hdfs put failed [{}]: {}".format(
            local_path, stderr.decode('utf-8', errors='replace')))


def hdfs_mkdir(hdfs_path, fs_url=None):
    subprocess.Popen(
        _hdfs_cmd('-mkdir', '-p', hdfs_path, fs_url=fs_url),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE
    ).communicate()


def hdfs_rm(hdfs_path, fs_url=None):
    proc = subprocess.Popen(
        _hdfs_cmd('-rm', '-f', hdfs_path, fs_url=fs_url),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    _, stderr = proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError("hdfs rm failed [{}]: {}".format(
            hdfs_path, stderr.decode('utf-8', errors='replace')))



def hdfs_ls_recursive(hdfs_path, fs_url=None):
    """Recursively list data-file full paths under hdfs_path (excludes dirs, _*, .*)."""
    proc = subprocess.Popen(
        _hdfs_cmd('-ls', '-R', hdfs_path, fs_url=fs_url),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    stdout, _ = proc.communicate()
    files = []
    for line in stdout.decode('utf-8', errors='replace').splitlines():
        parts = line.split()
        if len(parts) >= 8 and parts[0].startswith('-'):
            fname = os.path.basename(parts[-1])
            if not fname.startswith('_') and not fname.startswith('.'):
                files.append(parts[-1])
    return files


def find_source_files(source_hdfs, date_partition, recursive=True, filter_by_date=True, suffix='', fs_url=None):
    """Discover push source files: recurse into per-table subfolders and scope to the run date."""
    files = hdfs_ls_recursive(source_hdfs, fs_url) if recursive else hdfs_ls(source_hdfs, fs_url)
    if suffix:
        files = [f for f in files if f.endswith(suffix)]
    if filter_by_date and date_partition:
        files = [f for f in files if date_partition in os.path.basename(f)]
    return files



AUDIT_COLUMNS = ['app_id', 'partner', 'direction', 'env', 'date_partition',
                 'start_time', 'end_time', 'files_total', 'files_ok',
                 'files_failed', 'status']


def write_audit(cfg, record):
    """Append a one-line run summary to cfg['audit_path'] on HDFS. Non-fatal on failure."""
    audit_path = cfg.get('audit_path')
    if not audit_path:
        return
    fs_url = cfg.get('datahub_url')
    header = ",".join(AUDIT_COLUMNS)
    line   = ",".join(str(record.get(k, '')) for k in AUDIT_COLUMNS)
    fname  = "{}/aif_blob_{}_{}_{}_{}.csv".format(
        audit_path.rstrip('/'), record.get('partner', 'unknown'),
        record.get('direction', 'na'), record.get('date_partition', 'na'),
        record.get('app_id', 'na'))
    try:
        hdfs_mkdir(audit_path, fs_url)
        proc = subprocess.Popen(_hdfs_cmd('-put', '-f', '-', fname, fs_url=fs_url),
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        _, stderr = proc.communicate(input=(header + "\n" + line + "\n").encode('utf-8'))
        if proc.returncode == 0:
            log_info("Audit written: {}".format(fname))
        else:
            log_warn("Audit write failed (non-fatal): {}".format(
                stderr.decode('utf-8', errors='replace')))
    except Exception as exc:
        log_warn("Audit write error (non-fatal): {}".format(exc))



def make_staging_dir(cfg, label):
    root = cfg.get('staging_path', tempfile.gettempdir())
    path = os.path.join(root, "aif_blob_{}_{}".format(label, uuid.uuid4().hex[:12]))
    os.makedirs(path, exist_ok=True)
    return path



def _with_retry(fn, max_retries, label, delay=0, backoff=2):
    last_exc = None
    for attempt in range(1, max_retries + 1):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            if attempt < max_retries:
                log_warn("Retry {}/{} for [{}]: {}".format(attempt, max_retries, label, exc))
                wait = delay * (backoff ** (attempt - 1)) if delay else 0
                if wait:
                    log_info("Waiting {}s before retry...".format(wait))
                    time.sleep(wait)
    raise RuntimeError("Failed after {} retries [{}]: {}".format(max_retries, label, last_exc))



def _read_chunks(stream, size):
    while True:
        buf = stream.read(size)
        if not buf:
            return
        yield buf


def _pump(src, dst, counter):
    """Copy src -> dst in 1 MiB steps, counting bytes; always closes dst. Errors go to counter."""
    try:
        while True:
            buf = src.read(1024 * 1024)
            if not buf:
                break
            dst.write(buf)
            counter['bytes'] += len(buf)
    except Exception as exc:
        counter['error'] = exc
    finally:
        try:
            dst.close()
        except Exception:
            pass


def _stderr_text(errfile):
    errfile.seek(0)
    return errfile.read().decode('utf-8', errors='replace').strip()


def stream_to_blob(client, container, blob_name, hdfs_file, fs_url, pgp_cfg, block_bytes):
    """
    Stream hdfs_file -> [gpg --encrypt] -> block blob without writing anything to local disk.
    Raises on any failure; the blob is only committed after the whole stream is read, and
    both child processes' exit codes and the source byte count are checked first.
    Returns (source_bytes, uploaded_bytes).
    """
    expected = hdfs_size(hdfs_file, fs_url)
    if expected is None:
        log_warn("Could not read size of {} -- truncation check skipped".format(hdfs_file))

    cat_err = tempfile.TemporaryFile()
    gpg_err = tempfile.TemporaryFile()
    cat = subprocess.Popen(_hdfs_cmd('-cat', hdfs_file, fs_url=fs_url),
                           stdout=subprocess.PIPE, stderr=cat_err)
    counter = {'bytes': 0, 'error': None}

    def verify(gpg=None, pump=None):
        if pump is not None:
            pump.join()
        if gpg is not None:
            gpg.wait()
            if gpg.returncode != 0:
                raise RuntimeError("gpg encrypt failed for {}: {}".format(hdfs_file, _stderr_text(gpg_err)))
        if counter['error'] is not None:
            raise RuntimeError("stream copy failed for {}: {}".format(hdfs_file, counter['error']))
        cat.wait()
        if cat.returncode != 0:
            raise RuntimeError("hdfs cat failed [{}]: {}".format(hdfs_file, _stderr_text(cat_err)))
        if expected is not None and counter['bytes'] != expected:
            raise RuntimeError("size mismatch for {}: read {} bytes, HDFS reports {}".format(
                hdfs_file, counter['bytes'], expected))

    try:
        if pgp_cfg.get('enabled'):
            with encrypt_process(pgp_cfg.get('key_hdfs', ''), fs_url, gpg_err) as gpg:
                pump = threading.Thread(target=_pump, args=(cat.stdout, gpg.stdin, counter))
                pump.daemon = True
                pump.start()
                uploaded = client.upload_stream(container, blob_name, _read_chunks(gpg.stdout, block_bytes),
                                                before_commit=lambda: verify(gpg, pump))
            return counter['bytes'], uploaded

        def counting():
            for buf in _read_chunks(cat.stdout, block_bytes):
                counter['bytes'] += len(buf)
                yield buf
        uploaded = client.upload_stream(container, blob_name, counting(), before_commit=verify)
        return counter['bytes'], uploaded
    finally:
        if cat.poll() is None:
            cat.kill()
        cat.wait()
        cat.stdout.close()
        cat_err.close()
        gpg_err.close()


def push_blobs(cfg, client, container, hdfs_files, staging_prefix, fs_url, pgp_cfg):
    """
    Streams each HDFS source file (PGP-encrypting if pgp_cfg['enabled']) straight into
    container/staging_prefix/ -- no local temp files, so file size is not limited by local
    disk. Shared by the legacy single-feed run_push() and the multi-feed run_push_feed()
    so both stage files identically.
    pgp_cfg: {'enabled': bool, 'key_hdfs': str, 'ext': str}.
    Returns (uploaded_blobs, pushed_sources, failed) -- pushed_sources are full HDFS
    source paths (needed by callers for delete_source_after_push).
    """
    max_retries   = int(cfg.get('max_retries', 3))
    retry_delay   = int(cfg.get('retry_delay_seconds', 0))
    retry_backoff = int(cfg.get('retry_backoff_multiplier', 2))
    block_bytes   = int(cfg['stream_block_mb']) * 1024 * 1024

    uploaded_blobs = []
    pushed_sources = []
    failed         = []
    for hdfs_file in hdfs_files:
        fname = os.path.basename(hdfs_file)
        try:
            blob_name = "{}/{}{}".format(staging_prefix, fname,
                                         pgp_cfg.get('ext', '.gpg') if pgp_cfg.get('enabled') else '')
            source_bytes, uploaded_bytes = _with_retry(
                lambda hf=hdfs_file, bn=blob_name: stream_to_blob(
                    client, container, bn, hf, fs_url, pgp_cfg, block_bytes),
                max_retries, "stream:{}".format(fname), retry_delay, retry_backoff
            )
            log_info("Uploaded: {} (source {} bytes -> {} {} bytes)".format(
                blob_name, source_bytes, 'encrypted' if pgp_cfg.get('enabled') else 'uploaded', uploaded_bytes))
            uploaded_blobs.append(blob_name)
            pushed_sources.append(hdfs_file)
        except Exception as exc:
            log_error("FAILED [{}]: {}".format(fname, exc))
            failed.append(fname)

    return uploaded_blobs, pushed_sources, failed


def run_push(cfg, date_partition, client):
    """
    1. Discover CSVs from HDFS source (per-table subfolders, scoped to date_partition)
    2. PGP encrypt each (if pgp_enabled)
    3. Upload to blob staging/{date_partition}/
    4. Finalize only if every file succeeded: staging → outbound + trigger file
    Returns a summary dict for the audit record.
    """
    source_hdfs    = cfg['source_hdfs_path']
    container      = cfg['azure_container']
    staging_dir    = cfg.get('blob_target_dir', 'staging')
    pgp_cfg        = {
        'enabled':  str(cfg.get('pgp_enabled', 'false')).lower() in ('true', 'yes'),
        'key_hdfs': cfg.get('pgp_key_hdfs_path', ''),
        'ext':      cfg.get('pgp_extension', '.gpg'),
    }
    max_retries    = int(cfg.get('max_retries', 3))
    retry_delay    = int(cfg.get('retry_delay_seconds', 0))
    retry_backoff  = int(cfg.get('retry_backoff_multiplier', 2))
    blob_finalize  = str(cfg.get('blob_finalize', 'true')).lower() in ('true', 'yes')
    trigger_prefix = cfg.get('trigger_prefix', 'idpfeed_to_onem_success')
    delete_source  = str(cfg.get('delete_source_after_push', 'false')).lower() in ('true', 'yes')
    recursive      = str(cfg.get('source_recursive', 'true')).lower() in ('true', 'yes')
    filter_by_date = str(cfg.get('filter_by_date', 'true')).lower() in ('true', 'yes')
    source_suffix  = cfg.get('source_suffix', '.csv')
    fs_url         = cfg.get('datahub_url')

    staging_prefix = "{}/{}".format(staging_dir, date_partition)
    log_info("=== Push: {} → {}/{} ===".format(source_hdfs, container, staging_prefix))

    hdfs_files = find_source_files(source_hdfs, date_partition, recursive, filter_by_date, source_suffix, fs_url)
    if not hdfs_files:
        log_error("No files found in HDFS source: {} (date={}, recursive={}, suffix={})".format(
            source_hdfs, date_partition if filter_by_date else 'ANY', recursive, source_suffix))
        return {'files_total': 0, 'files_ok': 0, 'files_failed': 0, 'failed': [], 'status': 'NO_FILES'}
    log_info("Found {} files in HDFS source".format(len(hdfs_files)))

    uploaded_blobs, pushed_sources, failed = push_blobs(
        cfg, client, container, hdfs_files, staging_prefix, fs_url, pgp_cfg)

    log_info("Push staging complete: {} ok, {} failed".format(len(uploaded_blobs), len(failed)))

    if failed:
        log_error("{} file(s) failed — skipping finalize/trigger: {}".format(
            len(failed), ", ".join(failed)))
        return {'files_total': len(hdfs_files), 'files_ok': len(uploaded_blobs),
                'files_failed': len(failed), 'failed': failed, 'status': 'PARTIAL_FAIL'}

    if blob_finalize:
        _finalize(client, container, staging_prefix, date_partition, trigger_prefix)

    if delete_source:
        for src in pushed_sources:
            _with_retry(lambda s=src: hdfs_rm(s, fs_url),
                        max_retries, "hdfs_rm:{}".format(os.path.basename(src)),
                        retry_delay, retry_backoff)
            log_info("Removed source after push: {}".format(src))

    return {'files_total': len(hdfs_files), 'files_ok': len(uploaded_blobs),
            'files_failed': 0, 'failed': [], 'status': 'SUCCESS'}


def _finalize(client, container, staging_prefix, date_partition, trigger_prefix):
    """
    Replaces move_staging_to_outbound.sh + create_blob_trigger.sh.
    Copies each blob from staging/{date}/ → outbound/{date}/, deletes staging copy,
    then creates the trigger file inside outbound/{date}/.
    """
    outbound_prefix = "outbound/{}".format(date_partition)
    log_info("Finalizing: {} → {}".format(staging_prefix, outbound_prefix))

    staged_blobs = client.list_blobs(container, staging_prefix)
    if not staged_blobs:
        raise RuntimeError("No blobs found under {} — cannot finalize".format(staging_prefix))

    for blob_name in staged_blobs:
        fname = os.path.basename(blob_name)
        dest  = "{}/{}".format(outbound_prefix, fname)
        client.copy(container, blob_name, dest)
        client.delete(container, blob_name)
        log_info("Moved to outbound: {}".format(dest))

    trigger_blob = "{}/{}_{}.csv".format(outbound_prefix, trigger_prefix, date_partition)
    client.create_file(container, trigger_blob,
                       "IDP feed complete for {}\n".format(date_partition))
    log_info("Trigger created: {}".format(trigger_blob))



def run_push_feed(cfg, feed, date_partition, client):
    """
    Per-feed push for the --input_feed multi-feed mode:
      1. discover this feed's HDFS source files for date_partition
      2. validate expected_file_count (hard-fail this row when fail_on_mismatch=='Y')
      3. stage via the shared push_blobs() helper (no finalize here -- batch-level,
         see _finalize_feeds())
    Never raises -- one feed's failure must not stop the others.
    """
    feed_name        = feed.get('feed_name', '?')
    fs_url           = cfg.get('datahub_url')
    skip_if_empty    = str(feed.get('skip_if_empty', 'Y')).upper() == 'Y'
    fail_on_mismatch = str(feed.get('fail_on_mismatch', 'Y')).upper() == 'Y'

    def _summary(status, expected_count=None, actual_file_count=0, count_status='NOT_CHECKED',
                 files_total=0, files_ok=0, files_failed=0, pushed_sources=None):
        return {'feed_name': feed_name, 'status': status, 'control_status': 'NOT_APPLICABLE',
                'expected_file_count': expected_count if expected_count is not None else '',
                'actual_file_count': actual_file_count, 'count_status': count_status,
                'files_total': files_total, 'files_ok': files_ok, 'files_failed': files_failed,
                'pushed_sources': pushed_sources or []}

    try:
        log_info("=== Push feed [{}] (date={}) ===".format(feed_name, date_partition))

        source_hdfs = feed['source_hdfs_path']
        entity      = feed['blob_target_subdir']
        recursive   = str(feed.get('source_recursive', 'N')).upper() == 'Y'

        hdfs_files = find_source_files(source_hdfs, date_partition, recursive, True,
                                       feed.get('source_suffix', '.csv'), fs_url)

        expected_count = resolve_expected_count(feed)
        count_ok, count_status = validate_count(expected_count, hdfs_files)

        if not count_ok:
            log_error("Feed [{}]: expected {} file(s), found {} -- {}".format(
                feed_name, expected_count, len(hdfs_files),
                "skipping (fail_on_mismatch)" if fail_on_mismatch else "pushing anyway"))
            if fail_on_mismatch:
                return _summary('COUNT_MISMATCH', expected_count=expected_count,
                                actual_file_count=len(hdfs_files), count_status=count_status)

        if not hdfs_files:
            msg = "Feed [{}]: no files found for date {}".format(feed_name, date_partition)
            log_info(msg + " -- skipping (skip_if_empty)") if skip_if_empty else log_error(msg)
            return _summary('NO_FILES', expected_count=expected_count, count_status=count_status)

        log_info("Feed [{}]: found {} file(s) to push".format(feed_name, len(hdfs_files)))
        container      = feed.get('azure_container', cfg['azure_container'])
        staging_dir    = cfg.get('blob_target_dir', 'staging')
        staging_prefix = "{}/{}/{}".format(staging_dir, date_partition, entity)

        pgp_cfg = {
            'enabled':  str(feed.get('pgp_enabled', 'N')).upper() == 'Y',
            'key_hdfs': cfg.get('pgp_key_hdfs_path', ''),
            'ext':      cfg.get('pgp_extension', '.gpg'),
        }
        uploaded, pushed_sources, failed = push_blobs(
            cfg, client, container, hdfs_files, staging_prefix, fs_url, pgp_cfg)
        status = 'SUCCESS' if not failed else 'PARTIAL_FAIL'

        return _summary(status, expected_count=expected_count, actual_file_count=len(hdfs_files),
                        count_status=count_status, files_total=len(hdfs_files),
                        files_ok=len(uploaded), files_failed=len(failed), pushed_sources=pushed_sources)
    except Exception as exc:
        log_error("Feed [{}] failed: {}".format(feed_name, exc))
        return _summary('ERROR')


def _finalize_feeds(cfg, client, env, feed_rows, summaries, date_partition):
    """
    Batch-level finalize for multi-feed push: for every SUCCESSful row, moves its
    staged blobs from staging/{date}/{entity}/ to {env}/onem_feed/{entity}/, then
    writes exactly ONE shared completion trigger at {env}/control/onem/ once every
    successful row has been moved. A partial batch (any row PARTIAL_FAIL/ERROR/
    COUNT_MISMATCH) must never reach this function -- callers gate on exit_code==0
    first, mirroring _finalize()'s "a partial feed must never signal completion".
    """
    env_lc         = (cfg.get('blob_env_prefix') or env or '').lower()
    staging_dir    = cfg.get('blob_target_dir', 'staging')
    trigger_prefix = cfg.get('trigger_prefix', 'idpfeed_to_onem_success')
    feeds_by_name  = {f.get('feed_name', '?'): f for f in feed_rows}

    container  = None
    any_staged = False
    for summary in summaries:
        if summary['status'] != 'SUCCESS':
            continue
        feed   = feeds_by_name.get(summary['feed_name'])
        entity = feed['blob_target_subdir']
        row_container = feed.get('azure_container', cfg['azure_container'])
        if container is None:
            container = row_container
        elif container != row_container:
            raise RuntimeError("Mixed azure_container values across registry rows ({} vs {}) "
                               "-- a single shared batch trigger requires one container".format(
                                   container, row_container))

        staging_prefix = "{}/{}/{}".format(staging_dir, date_partition, entity)
        dest_prefix    = "{}/onem_feed/{}".format(env_lc, entity)
        log_info("Finalizing feed [{}]: {} → {}".format(summary['feed_name'], staging_prefix, dest_prefix))

        staged_blobs = client.list_blobs(container, staging_prefix.rstrip('/') + '/')
        for blob_name in staged_blobs:
            fname = os.path.basename(blob_name)
            dest  = "{}/{}".format(dest_prefix, fname)
            client.copy(container, blob_name, dest)
            client.delete(container, blob_name)
            log_info("Moved to onem_feed: {}".format(dest))
            any_staged = True

    if not any_staged:
        raise RuntimeError("No blobs found across any feed row -- cannot finalize")

    trigger_blob = "{}/control/onem/{}_{}.csv".format(env_lc, trigger_prefix, date_partition)
    client.create_file(container, trigger_blob,
                       "IDP feed complete for {}\n".format(date_partition))
    log_info("Trigger created: {}".format(trigger_blob))



def run_pull(cfg, date_partition, client):
    """
    1. List blobs recursively under blob_source_dir (Adobe drops one subfolder per table,
       e.g. campaign_feed/RecipientDeliveryLogReport/azauRecipientDeliveryLogReport_20260902.csv —
       there is no per-date subfolder, so date_partition is matched against the filename instead)
    2. Download each to local /tmp
    3. PGP decrypt if pgp_enabled and file ends with .pgp/.gpg
    4. Upload to HDFS landing path
    Returns a summary dict for the audit record.
    """
    container      = cfg['azure_container']
    source_dir     = cfg.get('blob_source_dir', 'inbound')
    target_hdfs    = cfg['target_hdfs_path'].replace('{date}', date_partition)
    pgp_enabled    = str(cfg.get('pgp_enabled', 'false')).lower() in ('true', 'yes')
    pgp_key_hdfs   = cfg.get('pgp_private_key_hdfs_path', '')
    pgp_passphrase = cfg.get('pgp_passphrase', None)
    skip_if_empty  = str(cfg.get('skip_if_empty', 'true')).lower() in ('true', 'yes')
    filter_by_date = str(cfg.get('filter_by_date', 'true')).lower() in ('true', 'yes')
    source_suffix  = cfg.get('source_suffix', '.csv')
    max_retries    = int(cfg.get('max_retries', 3))
    retry_delay    = int(cfg.get('retry_delay_seconds', 0))
    retry_backoff  = int(cfg.get('retry_backoff_multiplier', 2))
    fs_url         = cfg.get('datahub_url')

    blob_prefix = source_dir.rstrip('/') + '/'
    log_info("=== Pull: {}/{} (date={}) → {} ===".format(
        container, blob_prefix, date_partition, target_hdfs))

    all_blobs  = client.list_blobs(container, blob_prefix)
    data_blobs = [b for b in all_blobs
                  if not os.path.basename(b).startswith(('_', '.'))]
    if source_suffix:
        data_blobs = [b for b in data_blobs if source_suffix in b]
    if filter_by_date and date_partition:
        data_blobs = [b for b in data_blobs if date_partition in os.path.basename(b)]

    if not data_blobs:
        if skip_if_empty:
            log_info("No files found — skipping (skip_if_empty=true)")
        else:
            log_error("No files found under {}/{} for date {}".format(
                container, blob_prefix, date_partition))
        return {'files_total': 0, 'files_ok': 0, 'files_failed': 0, 'failed': [], 'status': 'NO_FILES'}

    log_info("Found {} files to pull".format(len(data_blobs)))
    hdfs_mkdir(target_hdfs, fs_url)

    pgp_cfg = {'enabled': pgp_enabled, 'key_hdfs': pgp_key_hdfs, 'passphrase': pgp_passphrase}
    landed, failed = land_blobs(cfg, client, container, data_blobs, target_hdfs, fs_url, pgp_cfg)

    status = 'SUCCESS' if not failed else 'PARTIAL_FAIL'
    log_info("Pull complete: {} landed, {} failed at {}".format(len(landed), len(failed), target_hdfs))
    if failed:
        log_error("Failed files: {}".format(", ".join(failed)))
    return {'files_total': len(data_blobs), 'files_ok': len(landed),
            'files_failed': len(failed), 'failed': failed, 'status': status}


def land_blobs(cfg, client, container, blobs, target_hdfs, fs_url, pgp_cfg):
    """
    Downloads each blob, PGP-decrypts if pgp_cfg['enabled'] and the filename ends
    .pgp/.gpg, then hdfs puts into target_hdfs. Shared by the legacy single-feed
    run_pull() and the multi-feed run_pull_feed() so both land files identically.
    pgp_cfg: {'enabled': bool, 'key_hdfs': str, 'passphrase': str|None}.
    Returns (landed, failed) filename lists.
    """
    max_retries   = int(cfg.get('max_retries', 3))
    retry_delay   = int(cfg.get('retry_delay_seconds', 0))
    retry_backoff = int(cfg.get('retry_backoff_multiplier', 2))

    temp_dir = make_staging_dir(cfg, "pull")
    landed   = []
    failed   = []
    try:
        for blob_name in blobs:
            fname    = os.path.basename(blob_name)
            local_dl = os.path.join(temp_dir, fname)
            try:
                _with_retry(
                    lambda bn=blob_name, lp=local_dl: client.download(container, bn, lp),
                    max_retries, "download:{}".format(fname), retry_delay, retry_backoff
                )

                has_pgp_ext = fname.endswith(('.pgp', '.gpg'))
                if has_pgp_ext:
                    unwrap_base64_payload(local_dl)
                is_ciphertext = has_pgp_ext and looks_like_pgp_payload(local_dl)
                plain_fname   = fname.rsplit('.', 1)[0] if has_pgp_ext else fname

                if is_ciphertext and pgp_cfg.get('enabled'):
                    local_plain  = os.path.join(temp_dir, plain_fname)
                    decrypt_file(local_dl, local_plain, pgp_cfg.get('key_hdfs', ''),
                                pgp_cfg.get('passphrase'), fs_url)
                    upload_local = local_plain
                    hdfs_target  = "{}/{}".format(target_hdfs, plain_fname)
                elif is_ciphertext:
                    log_warn("{}: payload is PGP-encrypted but pgp_enabled is off -- "
                             "landing still-encrypted".format(fname))
                    upload_local = local_dl
                    hdfs_target  = "{}/{}".format(target_hdfs, fname)
                else:
                    if has_pgp_ext and pgp_cfg.get('enabled'):
                        log_warn("{}: pgp_enabled=Y but payload is not OpenPGP data -- "
                                 "landing as plaintext {} (partner sent it unencrypted)".format(
                                     fname, plain_fname))
                    upload_local = local_dl
                    hdfs_target  = "{}/{}".format(target_hdfs, plain_fname)

                hdfs_put(upload_local, hdfs_target, fs_url)
                log_info("Landed: {}".format(os.path.basename(hdfs_target)))
                landed.append(fname)
            except Exception as exc:
                log_error("FAILED [{}]: {}".format(fname, exc))
                failed.append(fname)

    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)

    return landed, failed



AUDIT_COLUMNS_V2 = ['app_id', 'feed_name', 'partner', 'direction', 'env', 'date_partition',
                    'start_time', 'end_time', 'control_status', 'expected_file_count',
                    'actual_file_count', 'count_status', 'files_total', 'files_ok',
                    'files_failed', 'status']


def run_pull_feed(cfg, feed, date_partition, client):
    """
    Per-feed pull for the --input_feed multi-feed mode:
      1. resolve control status (only when is_control_file=='Y')
      2. discover + filter + select this feed's data blobs for date_partition
      3. validate expected_file_count (hard-fail this row when fail_on_mismatch=='Y')
      4. land via the shared land_blobs() helper
    Never raises -- one feed's failure must not stop the others.
    """
    feed_name        = feed.get('feed_name', '?')
    fs_url           = cfg.get('datahub_url')
    skip_if_empty    = str(feed.get('skip_if_empty', 'true')).lower() in ('true', 'yes')
    fail_on_mismatch = str(feed.get('fail_on_mismatch', 'Y')).upper() == 'Y'

    def _summary(status, control_status='NOT_APPLICABLE', expected_count=None,
                 actual_file_count=0, count_status='NOT_CHECKED',
                 files_total=0, files_ok=0, files_failed=0):
        return {'feed_name': feed_name, 'status': status, 'control_status': control_status,
                'expected_file_count': expected_count if expected_count is not None else '',
                'actual_file_count': actual_file_count, 'count_status': count_status,
                'files_total': files_total, 'files_ok': files_ok, 'files_failed': files_failed}

    try:
        log_info("=== Pull feed [{}] (date={}) ===".format(feed_name, date_partition))

        control_status = 'NOT_APPLICABLE'
        if feed.get('is_control_file', 'Y') == 'Y':
            control_blobs = filter_by_date(get_control_blobs(client, feed), date_partition)
            if not control_blobs:
                control_status = 'MISSING'
                msg = "Feed [{}]: control file missing for date {}".format(feed_name, date_partition)
                log_info(msg + " -- skipping (skip_if_empty)") if skip_if_empty else log_error(msg)
                return _summary('CONTROL_MISSING', control_status=control_status)
            control_status = 'FOUND'

        data_blobs = get_data_blobs(client, feed)
        data_blobs = filter_by_suffix(data_blobs, feed.get('source_suffix', '.csv'))
        data_blobs = filter_by_date(data_blobs, date_partition)
        data_blobs, warning = select_feed_files(feed, data_blobs)
        if warning:
            log_warn(warning)

        expected_count = resolve_expected_count(feed)
        count_ok, count_status = validate_count(expected_count, data_blobs)

        if not count_ok:
            log_error("Feed [{}]: expected {} file(s), found {} -- {}".format(
                feed_name, expected_count, len(data_blobs),
                "skipping (fail_on_mismatch)" if fail_on_mismatch else "landing anyway"))
            if fail_on_mismatch:
                return _summary('COUNT_MISMATCH', control_status=control_status,
                                expected_count=expected_count, actual_file_count=len(data_blobs),
                                count_status=count_status)

        if not data_blobs:
            msg = "Feed [{}]: no files found for date {}".format(feed_name, date_partition)
            log_info(msg + " -- skipping (skip_if_empty)") if skip_if_empty else log_error(msg)
            return _summary('NO_FILES', control_status=control_status,
                            expected_count=expected_count, count_status=count_status)

        log_info("Feed [{}]: found {} file(s) to pull".format(feed_name, len(data_blobs)))
        target_hdfs = feed['target_hdfs_path'].replace('{date}', date_partition)
        hdfs_mkdir(target_hdfs, fs_url)

        pgp_cfg = {
            'enabled':    str(feed.get('pgp_enabled', 'N')).upper() == 'Y',
            'key_hdfs':   cfg.get('pgp_private_key_hdfs_path', ''),
            'passphrase': cfg.get('pgp_passphrase'),
        }
        landed, failed = land_blobs(cfg, client, feed['azure_container'], data_blobs,
                                    target_hdfs, fs_url, pgp_cfg)
        status = 'SUCCESS' if not failed else 'PARTIAL_FAIL'

        return _summary(status, control_status=control_status, expected_count=expected_count,
                        actual_file_count=len(data_blobs), count_status=count_status,
                        files_total=len(data_blobs), files_ok=len(landed), files_failed=len(failed))
    except Exception as exc:
        log_error("Feed [{}] failed: {}".format(feed_name, exc))
        return _summary('ERROR')


def write_audit_batch(cfg, direction, env, date_partition, app_id, partner, summaries, start_time, end_time):
    """Append one CSV per run covering every feed row processed. Non-fatal on failure."""
    audit_path = cfg.get('audit_path')
    if not audit_path:
        return
    fs_url = cfg.get('datahub_url')
    lines  = [",".join(AUDIT_COLUMNS_V2)]
    for summary in summaries:
        record = dict(summary)
        record.update({'app_id': app_id, 'partner': partner, 'direction': direction, 'env': env,
                       'date_partition': date_partition, 'start_time': start_time, 'end_time': end_time})
        lines.append(",".join(str(record.get(k, '')) for k in AUDIT_COLUMNS_V2))
    fname = "{}/aif_blob_{}_{}_{}.csv".format(audit_path.rstrip('/'), direction, date_partition, app_id)
    try:
        hdfs_mkdir(audit_path, fs_url)
        proc = subprocess.Popen(_hdfs_cmd('-put', '-f', '-', fname, fs_url=fs_url),
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        _, stderr = proc.communicate(input=("\n".join(lines) + "\n").encode('utf-8'))
        if proc.returncode == 0:
            log_info("Audit written: {}".format(fname))
        else:
            log_warn("Audit write failed (non-fatal): {}".format(
                stderr.decode('utf-8', errors='replace')))
    except Exception as exc:
        log_warn("Audit write error (non-fatal): {}".format(exc))
