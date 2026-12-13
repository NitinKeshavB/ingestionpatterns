#!/usr/bin/env python
"""
Control-file resolution and expected-file-count validation for azure_blob's multi-feed
pull path (--input_feed mode).

get_data_blobs/get_control_blobs/select_feed_files port file_ingestion's aif_db_stage.py::
get_hdfs_files/get_latest_files, adapted from HDFS listStatus to AzureBlobClient.list_blobs.
Functions here return data and raise on real errors rather than logging directly --
aif_run.py does all logging, matching the existing blob_client.py/pgp_handler.py convention.
"""
import os


def get_data_blobs(client, feed):
    """Lists this feed's actual data-file location (blob_source_dir/source_blob_subdir).
    Always the real CSV data, regardless of is_control_file -- a control marker (when
    present) only gates WHETHER to proceed; it is never a stand-in for the data file
    itself (unlike file_ingestion's path-string-substitution approach, this module
    keeps data and control locations as separate explicit CSV columns, so there's
    nothing to derive -- just list the right prefix directly)."""
    container = feed['azure_container']
    prefix    = feed['blob_source_dir']
    name_frag = feed['source_blob_subdir']
    blobs = client.list_blobs(container, prefix.rstrip('/') + '/')
    return [b for b in blobs if name_frag in b]


def get_control_blobs(client, feed):
    """Lists this feed's control-marker location (control_blob_dir/control_file).
    Only meaningful when is_control_file=='Y' -- callers should not call this otherwise
    (control_blob_dir/control_file may be blank for feeds with no marker configured)."""
    container = feed.get('control_container') or feed['azure_container']
    prefix    = feed['control_blob_dir']
    name_frag = feed['control_file']
    blobs = client.list_blobs(container, prefix.rstrip('/') + '/')
    return [b for b in blobs if name_frag in b]


def filter_by_suffix(blobs, suffix):
    """Substring match, not endswith -- tolerates PGP-encrypted '<suffix>.pgp/.gpg' names."""
    if not suffix:
        return blobs
    return [b for b in blobs if suffix in b]


def filter_by_date(blobs, date_partition):
    """basename-substring filter -- same semantics as aif_run.py's existing filter_by_date."""
    if not date_partition:
        return blobs
    return [b for b in blobs if date_partition in os.path.basename(b)]


def select_feed_files(feed, date_scoped_blobs):
    """Port of file_ingestion's get_latest_files() take-all-vs-single distinction.
    azure_blob always runs against one explicit date_partition (already applied by the
    caller), so there's no 'latest across dates' ambiguity to infer here -- only whether
    more than one same-date file is unexpected. Returns (selected_blobs, warning_or_None).
    """
    if feed.get('is_multi_files', 'Y') == 'Y' or feed.get('is_timestamp_suffix', 'Y') == 'N':
        return date_scoped_blobs, None
    if len(date_scoped_blobs) > 1:
        warning = ("Feed {}: expected a single file for this date, found {} -- taking all; "
                   "count validation will catch a real mismatch").format(
                       feed.get('feed_name', '?'), len(date_scoped_blobs))
        return date_scoped_blobs, warning
    return date_scoped_blobs, None


def resolve_expected_count(feed):
    """Returns the configured expected_file_count as int, or None if unconfigured."""
    raw = feed.get('expected_file_count', '')
    if raw is None or str(raw).strip() == '':
        return None
    return int(raw)


def validate_count(expected_count, actual_files):
    """Returns (ok, status) -- status in NOT_CHECKED / MATCH / MISMATCH."""
    if expected_count is None:
        return True, 'NOT_CHECKED'
    ok = len(actual_files) == expected_count
    return ok, ('MATCH' if ok else 'MISMATCH')
