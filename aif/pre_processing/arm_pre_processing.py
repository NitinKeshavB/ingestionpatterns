#!/usr/bin/env python3

import argparse
import csv
import logging
import os
import re
import subprocess
import sys
from datetime import datetime

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s: [%(levelname)s]: %(name)s: %(message)s")


def run_cmd(cmd):
    logger.info("Executing command: {}".format(cmd))
    process = subprocess.Popen(
        cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, encoding="utf-8"
    )
    stdout, _ = process.communicate()
    if process.returncode != 0:
        logger.error("Command failed (exit {}): {}\nOutput: {}".format(process.returncode, cmd, stdout))
    else:
        logger.info("Command succeeded: {}".format(cmd))
    return process.returncode, stdout


def copy_from_abfs_upload(abfs_upload_dir, local_dir, patterns=None):
    if not os.path.exists(local_dir):
        os.makedirs(local_dir)
        logger.info("Created local processing directory: {}".format(local_dir))

    logger.info("Copying CSV files from ABFS upload location into processing folder")
    logger.info("ABFS upload location : {}".format(abfs_upload_dir))
    logger.info("Local processing dir : {}".format(local_dir))

    abfs_upload_dir = abfs_upload_dir.rstrip('/')

    if not patterns:
        cmd = 'hdfs dfs -copyToLocal -f "{}/*.csv" "{}/"'.format(abfs_upload_dir, local_dir)
        rc, out = run_cmd(cmd)
        if rc != 0:
            raise RuntimeError(
                "Failed to copy files from ABFS upload location '{}': {}".format(abfs_upload_dir, out)
            )
        return

    logger.info("Filtering ABFS files by patterns: {}".format(patterns))
    compiled_patterns = [re.compile(r"(?i){}".format(p)) for p in patterns]

    rc, out = run_cmd('hdfs dfs -ls "{}"'.format(abfs_upload_dir))
    if rc != 0:
        raise RuntimeError(
            "Failed to list ABFS upload location '{}': {}".format(abfs_upload_dir, out)
        )

    matched_any = False
    for line in out.splitlines():
        line = line.strip()
        if not line.lower().endswith('.csv'):
            continue
        remote_path = line.split()[-1]
        fname = os.path.basename(remote_path)
        if not any(p.search(fname) for p in compiled_patterns):
            continue

        matched_any = True
        cmd = 'hdfs dfs -copyToLocal -f "{}" "{}/"'.format(remote_path, local_dir)
        rc, out2 = run_cmd(cmd)
        if rc != 0:
            raise RuntimeError(
                "Failed to copy file '{}' from ABFS upload location: {}".format(remote_path, out2)
            )

    if not matched_any:
        logger.warning("No files in '{}' matched the given patterns: {}".format(abfs_upload_dir, patterns))


def move_matched_files_direct(abfs_source_dir, target_dir, patterns):
    abfs_source_dir = abfs_source_dir.rstrip('/')
    target_dir = target_dir.rstrip('/')

    logger.info("Direct mode: moving pattern-matched CSV files straight from source to target (no local processing)")
    logger.info("ABFS source dir : {}".format(abfs_source_dir))
    logger.info("ABFS target dir : {}".format(target_dir))
    logger.info("Patterns        : {}".format(patterns))

    compiled_patterns = [re.compile(r"(?i){}".format(p)) for p in patterns]

    rc, out = run_cmd('hdfs dfs -ls "{}"'.format(abfs_source_dir))
    if rc != 0:
        raise RuntimeError("Failed to list ABFS source location '{}': {}".format(abfs_source_dir, out))

    moved = 0
    for line in out.splitlines():
        line = line.strip()
        if not line.lower().endswith('.csv'):
            continue
        remote_path = line.split()[-1]
        fname = os.path.basename(remote_path)
        if not any(p.search(fname) for p in compiled_patterns):
            continue

        dest_path = "{}/{}".format(target_dir, fname)

        # Remove any existing file at the destination so the copy does not fail
        run_cmd('hdfs dfs -rm -f "{}"'.format(dest_path))

        # Use -cp (not -mv) since source and target may be on different filesystems
        # (e.g. default HDFS vs abfs://) and -mv does not support cross-filesystem moves.
        rc, out2 = run_cmd('hdfs dfs -cp "{}" "{}"'.format(remote_path, dest_path))
        if rc != 0:
            raise RuntimeError(
                "Failed to copy file '{}' to target '{}': {}".format(remote_path, dest_path, out2)
            )

        rc, out3 = run_cmd('hdfs dfs -rm -f "{}"'.format(remote_path))
        if rc != 0:
            raise RuntimeError(
                "Copied file '{}' to target but failed to remove source: {}".format(remote_path, out3)
            )

        logger.info("Moved file: {} -> {}".format(remote_path, dest_path))
        moved += 1

    if moved == 0:
        logger.warning("No files in '{}' matched the given patterns: {}".format(abfs_source_dir, patterns))
    else:
        logger.info("Moved {} file(s) directly from source to target".format(moved))


def clean_csv_file(file_path, debug=False):
    with open(file_path, 'rb') as fin:
        raw = fin.read()

    if debug:
        print("[DEBUG] {} raw start bytes: {}".format(os.path.basename(file_path), raw[:12].__repr__()))
    
    removed_info = {
        'removed_utf8_bom_bytes': False,
        'removed_bom_char': False,
        'removed_literal_chars': False,
        'removed_crlf': False,
        'original_decode': None,
    }

    if raw.startswith(b'\xef\xbb\xbf'):
        raw = raw[3:]
        removed_info['removed_utf8_bom_bytes'] = True
        if debug:
            print("[DEBUG] Removed UTF-8 BOM bytes from start of file")

    try:
        text = raw.decode('utf-8')
        removed_info['original_decode'] = 'utf-8'
        if debug:
            print("[DEBUG] Decoded file content as UTF-8 successfully")
    except UnicodeDecodeError:
        text = raw.decode('latin-1')
        removed_info['original_decode'] = 'latin-1'
        if debug:
            print("[DEBUG] Decoding as UTF-8 failed - decoded as Latin-1 successfully")

    if debug:
        print("[DEBUG] text start (repr): {}".format(repr(text[:12])))

    removed_info['removed_crlf'] = '\r' in text
    text = text.replace('\r\n', '\n').replace('\r', '\n')
    if debug:
        print("[DEBUG] Converted CRLF to LF: {}".format(removed_info['removed_crlf']))

    leading_pattern = re.compile(r'^(?:\ufeff|ï»¿|[\x00-\x1F\x7F])+')
    new_text, num_subs = leading_pattern.subn('', text)
    
    if num_subs > 0:
        if '\ufeff' in text[:6]:
            removed_info['removed_bom_char'] = True
            if text.startswith('ï»¿'):
                removed_info['removed_literal_chars'] = True
            if debug:
                print("[DEBUG] Removed BOM character from start of file")

    lines = new_text.splitlines(keepends=True)
    if lines and lines[0].strip() == '':
        if debug:
            print("[DEBUG] Removed leading empty line from file")
        lines = lines[1:]

    final_text = ''.join(lines)
    with open(file_path, 'w', encoding='utf-8', newline='') as fout:
        fout.write(final_text)

    if debug:
        print("[DEBUG] Wrote cleaned file as UTF-8: {}".format(file_path))
        print("[DEBUG] Removed info: {}".format(removed_info))
    
    return removed_info


def _detect_dialect(sample_path):
    with open(sample_path, "r", encoding="utf-8", errors="replace", newline="") as fobj:
        sample = fobj.read(8192)
    if not sample:
        return csv.excel
    try:
        return csv.Sniffer().sniff(sample, delimiters=",\t|;")
    except csv.Error:
        return csv.excel


def _normalize_header(columns):
    return [col.strip() for col in columns]


def combine_group(input_files, output_path, strict_header=True, encoding="utf-8"):
    if not input_files:
        raise ValueError("No input files provided to combine_group")

    logger.info("Combining {} file(s) into: {}".format(len(input_files), output_path))
    out_dir = os.path.dirname(output_path)
    if out_dir and not os.path.exists(out_dir):
        os.makedirs(out_dir)

    header_ref = None
    first_written = False
    row_count = 0

    with open(output_path, "w", encoding=encoding, newline='') as out_f:
        writer = None

        for original_path in input_files:
            dialect = _detect_dialect(original_path)
            with open(original_path, "r", encoding=encoding, errors="replace", newline="") as in_f:
                reader = csv.reader(in_f, dialect)
                try:
                    header = next(reader)
                except StopIteration:
                    continue

                norm_header = _normalize_header(header)

                if header_ref is None:
                    header_ref = norm_header
                    writer = csv.writer(out_f, delimiter=",")
                    writer.writerow(header_ref)
                    first_written = True
                    logger.info("Header written with {} columns from: {}".format(
                        len(header_ref), original_path))
                elif strict_header and norm_header != header_ref:
                    raise ValueError(
                        "Header mismatch in file '{}'. Expected: {} | Found: {}".format(
                            original_path, header_ref, norm_header
                        )
                    )

                for row in reader:
                    if not row:
                        continue
                    writer.writerow(row)
                    row_count += 1

    if not first_written:
        raise ValueError("All files were empty. No output generated.")

    logger.info("Combined {} rows into output file: {}".format(row_count, output_path))


def combine_arm_files(input_dir, target_dir, pattern_specs=None, strict_header=True, encoding="utf-8"):
    if not pattern_specs:
        raise ValueError("pattern_specs cannot be None or empty. Please provide at least one pattern.")

    logger.info("Starting combine_arm_files")
    logger.info("Processing directory (combine happens here): {}".format(input_dir))
    logger.info("Target directory (ABFS, files moved here after processing): {}".format(target_dir))

    if not os.path.isdir(input_dir):
        raise RuntimeError("Input directory does not exist: {}".format(input_dir))
    
    all_files = [os.path.join(input_dir, f) for f in os.listdir(input_dir) if os.path.isfile(os.path.join(input_dir, f))]
    csv_files = [path for path in all_files if path.lower().endswith(".csv")]

    logger.info("Found {} CSV files".format(len(csv_files)))

    outputs = {}
    moved_files = set()

    def _move_file_to_target(local_path):
        base_name = os.path.basename(local_path)
        dest_path = "{}/{}".format(target_dir.rstrip('/'), base_name)

        # Remove any existing file at the destination so moveFromLocal does not fail
        run_cmd('hdfs dfs -rm -f "{}"'.format(dest_path))

        rc, out = run_cmd('hdfs dfs -moveFromLocal "{}" "{}"'.format(local_path, dest_path))
        if rc != 0:
            raise RuntimeError(
                "Failed to move file to target: {} -> {} | {}".format(local_path, dest_path, out)
            )

        logger.info("Moved file to target: {} -> {}".format(local_path, dest_path))
        return dest_path

    for regex, output_prefix in pattern_specs:
        compiled = re.compile(regex)
        matched = [path for path in csv_files if compiled.search(os.path.basename(path))]

        if not matched:
            logger.warning("No files matched pattern '{}'".format(regex))
            continue

        matched = sorted(matched, key=lambda p: os.path.basename(p).lower())
        output_date = datetime.today().strftime("%Y%m%d")
        out_name = "mrt_{}_{}.csv".format(output_prefix.lower(), output_date)
        out_path = os.path.join(input_dir, out_name)

        logger.info("Combining {} file(s) for pattern '{}' -> {}".format(len(matched), regex, out_path))
        try:
            combine_group(
                input_files=matched,
                output_path=out_path,
                strict_header=strict_header,
                encoding=encoding,
            )

            for path in matched:
                if path in moved_files:
                    continue
                _move_file_to_target(path)
                moved_files.add(path)

            target_out_path = _move_file_to_target(out_path)

            outputs[output_prefix] = target_out_path
            logger.info("Successfully created and moved to target: {}".format(target_out_path))
        except Exception as e:
            logger.error("Failed to combine files for pattern '{}': {}".format(regex, str(e)))
            raise

    logger.info("combine_arm_files completed. Generated {} output file(s)".format(len(outputs)))
    return outputs

def parse_cmd_args():
    parser = argparse.ArgumentParser(
        description="Generic CSV combiner: group local files by pattern, combine each group into one output file."
    )

    requiredNamed = parser.add_argument_group('required named arguments')

    requiredNamed.add_argument(
        '--env',
        help='Environment [DEV, QA, UAT, PROD]',
        required=True
    )

    requiredNamed.add_argument(
        '--abfs_source_dir',
        help='ABFS directory where users upload input CSV files (e.g. .../Results_Assumptions_Upload)',
        required=True
    )

    requiredNamed.add_argument(
        '--source_dir',
        help='Local processing directory: files are copied here from --abfs_source_dir and combined in place',
        required=True
    )

    requiredNamed.add_argument(
        '--target_dir',
        help='ABFS target directory where original and combined CSV files are moved to after processing',
        required=True
    )

    requiredNamed.add_argument(
        '--patterns',
        help=(
            'Comma-separated list of patterns to match in filenames. '
            'Each pattern is used as both the regex (case-insensitive) and the output file prefix. '
            'Example: "Assumptions,Results"'
        ),
        required=True
    )

    optionalNamed = parser.add_argument_group('optional named arguments')

    optionalNamed.add_argument(
        '--strict_header',
        help='Validate that all files in a group have identical column headers (default: true)',
        choices=['true', 'false'],
        default='true'
    )

    optionalNamed.add_argument(
        '--debug',
        help='Enable debug mode for CSV cleaning (default: false)',
        choices=['true', 'false'],
        default='false'
    )

    optionalNamed.add_argument(
        '--process',
        help=(
            'If true (default), copy pattern-matched files to --source_dir, clean and combine them, '
            'then move originals + combined output to --target_dir (current behavior). '
            'If false, skip local processing entirely and just move pattern-matched CSV files '
            'directly from --abfs_source_dir to --target_dir.'
        ),
        choices=['true', 'false'],
        default='true'
    )

    return parser.parse_args()


if __name__ == '__main__':

    args = parse_cmd_args()
    env = args.env.lower()

    debug_mode = args.debug.lower() == 'true'
    strict_header = args.strict_header.lower() == 'true'

    abfs_source = args.abfs_source_dir
    source = args.source_dir
    target = args.target_dir

    raw_patterns = [p.strip() for p in args.patterns.split(',') if p.strip()]
    if not raw_patterns:
        logger.error("--patterns cannot be empty.")
        sys.exit(1)
    pattern_specs = [(r"(?i){}".format(p), p) for p in raw_patterns]

    process_locally = args.process.lower() == 'true'

    logger.info("=" * 80)
    logger.info("combine_arm_files -- started")
    logger.info("Environment       : {}".format(env.upper()))
    logger.info("ABFS source dir   : {}".format(abfs_source))
    logger.info("Local processing  : {}".format(source))
    logger.info("ABFS Target dir  : {}".format(target))
    logger.info("Patterns          : {}".format(raw_patterns))
    logger.info("Strict hdr        : {}".format(strict_header))
    logger.info("Process mode      : {}".format("clean+combine" if process_locally else "direct move"))
    logger.info("=" * 80)

    if not process_locally:
        try:
            move_matched_files_direct(abfs_source, target, raw_patterns)
        except Exception as e:
            logger.error("Direct move failed: {}".format(str(e)))
            sys.exit(1)

        logger.info("=" * 80)
        logger.info("Processing completed successfully (direct move mode)")
        logger.info("=" * 80)
        sys.exit(0)

    try:
        copy_from_abfs_upload(abfs_source, source, patterns=raw_patterns)
    except Exception as e:
        logger.error("Failed to copy files from ABFS upload location: {}".format(str(e)))
        sys.exit(1)

    logger.info("Cleaning source CSV files in: {}".format(source))
    if os.path.isdir(source):
        for fname in os.listdir(source):
            if fname.lower().endswith('.csv'):
                fpath = os.path.join(source, fname)
                try:
                    clean_csv_file(fpath, debug=debug_mode)
                except Exception as e:
                    logger.error("Error cleaning file {}: {}".format(fname, str(e)))

    try:
        outputs = combine_arm_files(
            input_dir=source,
            target_dir=target,
            pattern_specs=pattern_specs,
            strict_header=strict_header,
        )

        if outputs:
            logger.info("Generated output files:")
            for prefix, fpath in outputs.items():
                logger.info("  {} -> {}".format(prefix, fpath))
        else:
            logger.warning("No output files were generated. Check source directory and patterns.")

    except Exception as e:
        logger.error("combine_arm_files failed: {}".format(str(e)))
        sys.exit(1)

    logger.info("=" * 80)
    logger.info("Processing completed successfully")
    logger.info("=" * 80)