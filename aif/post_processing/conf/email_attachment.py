import argparse
import logging
import mimetypes
import os
import platform
import sys
import tempfile
import zipfile
import csv
from datetime import datetime
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from subprocess import CalledProcessError, PIPE, Popen, check_call

from pyspark.sql import SparkSession

MAIL_FROM     = os.getenv("MAIL_FROM",     "idp_cloud@allianz.com.au")
HADOOP_BIN    = os.getenv("HADOOP_BIN",    "hdfs")
SENDMAIL_PATH = os.getenv("SENDMAIL_PATH", "/usr/sbin/sendmail")
CHUNK_SIZE    = 8 * 1024 * 1024

DB_NAME_SUFFIX = os.getenv("DB_NAME_SUFFIX", "wc_mrt")

CONFIG_TABLE_NAME = "extracts_email_config"
AUDIT_TABLE_NAME  = "extracts_email_audit"

AUDIT_COLUMNS = [
    "group_name",
    "file_name_template",
    "resolved_source_filename",
    "attachment_display_name",
    "zip_name",
    "source_type",
    "source_path",
    "recipients",
    "record_count",
    "start_dt",
    "end_dt",
    "status",
    "error_message",
    "sent_ts",
]

DELIVERED_STATUSES = ("SENT", "SENT_ZIP", "RESENT", "RESENT_ZIP")


def _normalise_args(argv: list) -> list:
    _flag_map = {
        "--group_name":     "--group-name",
        "--file_name":      "--file-name",
        "--start_date":     "--start-dt",
        "--start-date":     "--start-dt",
        "--start_dt":       "--start-dt",
        "--end_date":       "--end-dt",
        "--end-date":       "--end-dt",
        "--end_dt":         "--end-dt",
        "--resend_flag":    "--resend-flag",
        "--execution_flag": "--execution-flag",
    }

    normalised = []
    i = 0
    while i < len(argv):
        token = argv[i]
        if "=" in token and token.startswith("--"):
            flag, val = token.split("=", 1)
            flag = _flag_map.get(flag.lower(), flag)
            token = f"{flag}={val}"
        else:
            token = _flag_map.get(token.lower(), token)

        if token in ("--start-dt", "--end-dt") and i + 1 < len(argv):
            normalised.append(token)
            i += 1
            date_val = argv[i]
            if len(date_val) == 10 and date_val[4] == "-" and date_val[7] == "-":
                date_val = date_val.replace("-", "")
            normalised.append(date_val)
            i += 1
            continue

        normalised.append(token)
        i += 1

    return normalised


def resolve_db(env: str) -> str:
    key = (env or "").strip().lower()
    if not key:
        print("ERROR: --env was not provided (and env/ENV OS variable is not set).")
        sys.exit(1)
    first_letter = key[0]
    return f"{first_letter}_{DB_NAME_SUFFIX}"


def setup_logging() -> logging.Logger:
    logger = logging.getLogger("email_attachment")
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    h = logging.StreamHandler()
    h.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s",
                                     datefmt="%Y-%m-%d %H:%M:%S"))
    logger.addHandler(h)
    return logger


def _as_bool(value, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip()
    if not text:
        return default
    return text.upper() in ("Y", "YES", "TRUE", "1")


def load_rows(spark: SparkSession, config_full_name: str,
              group_name: str = "") -> list:
    try:
        print(f"DEBUG load_rows: running MSCK REPAIR TABLE {config_full_name} ...")
        spark.sql(f"MSCK REPAIR TABLE {config_full_name}")
        print("DEBUG load_rows: MSCK REPAIR TABLE completed OK.")
    except Exception as exc:
        print(f"WARN load_rows: MSCK REPAIR TABLE failed (non-fatal): {exc}")

    try:
        df = spark.sql(f"SELECT * FROM {config_full_name}")
    except Exception as exc:
        print(f"ERROR: Could not read config table '{config_full_name}': {exc}")
        sys.exit(1)

    required = {"extract_file_name", "source_type", "source_path", "recipients", "is_header"}
    missing  = required - set(df.columns)
    if missing:
        print(f"ERROR: Config table '{config_full_name}' is missing columns: {sorted(missing)}")
        sys.exit(1)

    rows = [r.asDict() for r in df.collect()]

    loaded_groups = sorted({(r.get("group_name") or "").strip() for r in rows})
    print(f"DEBUG load_rows: loaded {len(rows)} row(s) from '{config_full_name}'. "
          f"group_name values found: {loaded_groups}")

    if not rows:
        print(f"ERROR: Config table '{config_full_name}' returned 0 rows after MSCK REPAIR TABLE.")
        sys.exit(1)

    return rows


def rows_for_group(rows: list, group_name: str) -> list:
    want = group_name.strip().lower()
    matched = [r for r in rows
               if (r.get("group_name") or "").strip().lower() == want]
    if not matched:
        available = sorted({(r.get("group_name") or "").strip() for r in rows})
        print(f"ERROR: group_name '{group_name}' not found in config table.")
        print(f"       Available group_name values in loaded rows: {available}")
        sys.exit(1)
    return matched


def row_for_file(rows: list, file_name: str) -> dict:
    for r in rows:
        if (r.get("extract_file_name") or "").strip() == file_name.strip():
            return r
    print(f"ERROR: file_name '{file_name}' not found in config table.")
    sys.exit(1)


def _to_mmmyy(yyyymmdd: str) -> str:
    return datetime.strptime(yyyymmdd, "%Y%m%d").strftime("%b%y")


def _to_mmmyy_full(yyyymmdd: str) -> str:
    return datetime.strptime(yyyymmdd, "%Y%m%d").strftime("%B%y")


def resolve_filename(template: str, start_dt: str, end_dt: str) -> str:
    if not template:
        return template
    result = template
    replacements = [
        ("FRYYMMDD",    start_dt, "start-dt", lambda d: d),
        ("TOYYMMDD",    end_dt,   "end-dt",   lambda d: d),
        ("FFYYMMDD",    start_dt, "start-dt", lambda d: d),
        ("YYYYMMDD",    start_dt, "start-dt", lambda d: d),
        ("yyyymmdd",    start_dt, "start-dt", lambda d: d),
        ("MMMYYYYFULL", start_dt, "start-dt", _to_mmmyy_full),
        ("MMMYY",       start_dt, "start-dt", _to_mmmyy),
    ]
    for placeholder, date_val, arg_name, transform in replacements:
        if placeholder in result:
            if not date_val:
                print(f"ERROR: '{placeholder}' present in template but "
                      f"--{arg_name} was not provided. Template: {template}")
                sys.exit(1)
            result = result.replace(placeholder, transform(date_val))
    return result


def _chunked_copy(src: str, dst: str) -> None:
    with open(src, "rb") as fin, open(dst, "wb") as fout:
        while True:
            chunk = fin.read(CHUNK_SIZE)
            if not chunk:
                break
            fout.write(chunk)


def fetch_file(source_type: str, source_path: str, filename: str,
               local_dir: str, logger: logging.Logger) -> str:
    source_type = (source_type or "").strip().lower()
    dst = os.path.join(local_dir, filename)

    if source_type == "local":
        src = os.path.join(source_path, filename)
        if not os.path.isfile(src):
            raise FileNotFoundError(f"Local file not found: {src}")
        logger.info("Copying local file: %s", src)
        _chunked_copy(src, dst)

    elif source_type in ("hdfs", "abfs"):
        remote = f"{source_path.rstrip('/')}/{filename}"
        logger.info("Downloading %s: %s", source_type.upper(), remote)
        try:
            check_call([HADOOP_BIN, "dfs", "-get", remote, dst])
        except CalledProcessError as exc:
            raise FileNotFoundError(f"Failed to download {remote}: {exc}") from exc
        if not os.path.isfile(dst):
            raise FileNotFoundError(f"File not present after download: {dst}")

    else:
        raise ValueError(f"Unsupported source_type: '{source_type}'")

    return dst


def count_data_records(filepath: str, has_header: bool = True) -> int:
    ext = Path(filepath).suffix.lower()
    if ext in (".csv", ".txt"):
        with open(filepath, "r", encoding="utf-8", errors="replace", newline="") as fh:
            reader = csv.reader(fh)
            row_count = sum(1 for row in reader if any(cell.strip() for cell in row))
        if has_header and row_count > 0:
            row_count -= 1
        return row_count
    return -1


def load_delivered_filenames(spark: SparkSession, audit_full_name: str,
                             group_name: str, start_dt: str, end_dt: str,
                             logger: logging.Logger) -> set:
    safe_start_dt = (start_dt or "").replace("'", "''")
    status_list_sql = ", ".join(f"'{s}'" for s in DELIVERED_STATUSES)

    try:
        df = spark.sql(f"""
            SELECT group_name, resolved_source_filename, end_dt
            FROM {audit_full_name}
            WHERE start_dt = '{safe_start_dt}'
              AND status IN ({status_list_sql})
        """)
        rows = df.collect()
    except Exception as exc:
        logger.warning(
            "load_delivered_filenames: could not query %s (%s) -- "
            "assuming no prior deliveries for this run.", audit_full_name, exc)
        return set()

    want_group = (group_name or "").strip().lower()
    want_end   = (end_dt or "").strip()

    delivered = set()
    for r in rows:
        if (r["group_name"] or "").strip().lower() != want_group:
            continue
        if (r["end_dt"] or "").strip() != want_end:
            continue
        for fn in (r["resolved_source_filename"] or "").split(","):
            fn = fn.strip()
            if fn:
                delivered.add(fn)

    logger.info(
        "load_delivered_filenames: %d file(s) already delivered for "
        "group='%s' start_dt='%s' end_dt='%s'.",
        len(delivered), group_name, start_dt, end_dt)
    return delivered


def _parse_recipients(recipients: str) -> list:
    return [r.strip()
            for r in (recipients or "").replace(";", ",").split(",")
            if r.strip()]


def _is_sendmail_available() -> bool:
    if platform.system() == "Windows":
        return False
    return os.path.isfile(SENDMAIL_PATH) and os.access(SENDMAIL_PATH, os.X_OK)


def _build_mime(subject: str, body: str, recipients_text: str,
                attachments: list) -> MIMEMultipart:
    msg = MIMEMultipart()
    msg["Subject"] = subject
    msg["From"]    = MAIL_FROM
    msg["To"]      = recipients_text
    msg.attach(MIMEText(body, "plain"))

    for local_path, display_name in attachments:
        path = Path(local_path)
        mime_type, _ = mimetypes.guess_type(display_name or path.name)
        maintype, subtype = (
            mime_type.split("/", 1) if mime_type
            else ("application", "octet-stream")
        )
        part = MIMEBase(maintype, subtype)
        payload = bytearray()
        with open(path, "rb") as fh:
            while True:
                chunk = fh.read(CHUNK_SIZE)
                if not chunk:
                    break
                payload.extend(chunk)
        part.set_payload(bytes(payload))
        encoders.encode_base64(part)
        name = (display_name or path.name).strip()
        part.add_header("Content-Disposition", f'attachment; filename="{name}"')
        msg.attach(part)
    return msg


def send_email(subject: str, body: str, recipients_text: str,
               attachments: list, logger: logging.Logger) -> None:
    recipients = _parse_recipients(recipients_text)
    if not recipients:
        raise RuntimeError(
            "No recipients configured for this file/group in the config "
            "table's 'recipients' column."
        )

    if not _is_sendmail_available():
        raise RuntimeError(
            f"sendmail not found / not executable at '{SENDMAIL_PATH}'. "
            "Set the SENDMAIL_PATH environment variable to a valid binary."
        )

    msg = _build_mime(subject, body, recipients_text, attachments)
    logger.info("Sending via sendmail to: %s", recipients_text)

    proc = Popen(
        [SENDMAIL_PATH, "-v", "-t", "-f", MAIL_FROM],
        stdin=PIPE, stdout=PIPE, stderr=PIPE,
    )
    _, stderr = proc.communicate(msg.as_bytes())
    if proc.returncode != 0:
        raise RuntimeError(stderr.decode("utf-8", errors="replace"))
    logger.info("sendmail exited 0 -- message accepted for delivery.")


def create_zip(zip_path: str, members: list, logger: logging.Logger) -> None:
    logger.info("Creating zip: %s  (%d file(s))",
                os.path.basename(zip_path), len(members))
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for local_path, arc_name in members:
            zf.write(local_path, arcname=arc_name)


def _audit_record(group_name, row, source_filename, display_name,
                  zip_name, record_count, status, start_dt, end_dt, error=""):
    return {
        "group_name":               group_name                          or "",
        "file_name_template":       row.get("extract_file_name", "")    or "",
        "resolved_source_filename": source_filename                     or "",
        "attachment_display_name":  display_name                        or "",
        "zip_name":                 zip_name                            or "",
        "source_type":              row.get("source_type", "")          or "",
        "source_path":              row.get("source_path", "")          or "",
        "recipients":               row.get("recipients",  "")          or "",
        "record_count":             str(record_count),
        "start_dt":                 start_dt                            or "",
        "end_dt":                   end_dt                              or "",
        "status":                   status,
        "error_message":            error,
        "sent_ts":                  datetime.utcnow(),
    }


def write_audit(spark: SparkSession, records: list,
                audit_full_name: str, logger: logging.Logger) -> None:
    if not records:
        logger.warning("write_audit called with empty records list -- nothing to write.")
        return

    logger.info("write_audit: writing %d record(s) to %s", len(records), audit_full_name)

    try:
        audit_df = spark.createDataFrame(records).select(*AUDIT_COLUMNS)

        logger.info("write_audit: DataFrame schema:")
        audit_df.printSchema()
        logger.info("write_audit: First record preview:")
        audit_df.show(1, truncate=False)

        audit_df.write.insertInto(audit_full_name, overwrite=False)

        logger.info("write_audit: successfully appended %d row(s) to %s",
                    len(records), audit_full_name)

    except Exception as exc:
        logger.error("write_audit: FAILED for %s: %s", audit_full_name, exc)
        raise


def process_rows(spark: SparkSession, rows: list, group_name: str,
                 start_dt: str, end_dt: str, audit_full_name: str,
                 logger: logging.Logger, resend_flag: bool = False) -> None:
    audit       = []
    zip_buckets = {}
    zip_meta    = {}
    zip_rows    = {}
    standalone  = []

    delivered_filenames = load_delivered_filenames(
        spark, audit_full_name, group_name, start_dt, end_dt, logger)

    logger.info("resend_flag=%s", "Y" if resend_flag else "N")

    with tempfile.TemporaryDirectory() as tmp_dir:

        for row in rows:
            source_type   = (row.get("source_type")  or "").strip()
            source_path   = (row.get("source_path")  or "").strip()
            recipients    = (row.get("recipients")   or "").strip()
            subject       = (row.get("subject")      or
                             f"[{row.get('extract_file_name', '')}]").strip()
            send_if_empty = _as_bool(row.get("send_if_empty"), default=True)
            zip_flag      = _as_bool(row.get("zip_flag"),      default=False)
            has_header    = _as_bool(row.get("is_header"),     default=True)

            source_filename = resolve_filename(
                row.get("extract_file_name", ""), start_dt, end_dt)
            display_name = resolve_filename(
                (row.get("rename_file") or "").strip() or row.get("extract_file_name", ""),
                start_dt, end_dt,
            )
            zip_name = resolve_filename(
                (row.get("zip_name") or "").strip(), start_dt, end_dt)

            was_delivered = source_filename in delivered_filenames

            if was_delivered and not resend_flag:
                logger.info("Skipping %s: already delivered for group='%s' "
                           "start_dt=%s end_dt=%s. (Set --resend-flag Y to "
                           "override.)",
                           source_filename, group_name, start_dt, end_dt)
                audit.append(_audit_record(
                    group_name, row, source_filename, display_name,
                    zip_name, -1, "ALREADY_DELIVERED", start_dt, end_dt,
                    "File already sent successfully in a previous run for "
                    "this group_name/start_dt/end_dt"))
                continue

            if was_delivered and resend_flag:
                logger.info("resend_flag=Y for %s -- was already delivered, "
                           "will resend and audit as RESENT/RESENT_ZIP.",
                           source_filename)

            if not _parse_recipients(recipients):
                logger.error("Skipping %s: no recipients configured.", source_filename)
                audit.append(_audit_record(
                    group_name, row, source_filename, display_name,
                    zip_name, -1, "MISSING_RECIPIENTS", start_dt, end_dt,
                    "recipients column is empty in config table"))
                continue

            try:
                local_file = fetch_file(
                    source_type, source_path, source_filename, tmp_dir, logger)
            except (FileNotFoundError, ValueError) as exc:
                logger.error("Fetch failed for %s: %s", source_filename, exc)
                audit.append(_audit_record(
                    group_name, row, source_filename, display_name,
                    zip_name, -1, "FETCH_FAILED", start_dt, end_dt, str(exc)))
                continue

            record_count = count_data_records(local_file, has_header=has_header)
            if record_count == 0 and not send_if_empty:
                logger.info("Skipping (0 records, send_if_empty=N): %s", source_filename)
                audit.append(_audit_record(
                    group_name, row, source_filename, display_name,
                    zip_name, 0, "SKIPPED_EMPTY", start_dt, end_dt))
                continue

            is_resend_of_delivered = was_delivered and resend_flag
            if zip_flag and zip_name:
                key = (recipients, subject, zip_name)
                zip_buckets.setdefault(key, []).append((local_file, display_name))
                zip_meta[key] = (subject, recipients, zip_name)
                zip_rows.setdefault(key, []).append(
                    (row, source_filename, display_name, record_count, is_resend_of_delivered))
            else:
                standalone.append((subject, recipients, local_file, display_name,
                                   record_count, row, is_resend_of_delivered))

        for key, members in zip_buckets.items():
            subject, recipients, zip_name = zip_meta[key]
            zip_path = os.path.join(tmp_dir, zip_name)
            _zip_file_rows   = zip_rows.get(key, [])
            _total_records   = sum(rc for _, _, _, rc, _ in _zip_file_rows)
            _all_src_files   = ", ".join(sf for _, sf, _, _, _ in _zip_file_rows)
            _all_disp_names  = ", ".join(dn for _, _, dn, _, _ in _zip_file_rows)
            _any_resend      = any(fr for _, _, _, _, fr in _zip_file_rows)
            _first_row       = _zip_file_rows[0][0] if _zip_file_rows else {
                "extract_file_name": "", "source_type": "",
                "source_path": "", "recipients": recipients, "path": ""}
            _paths = sorted({
                (r.get("path") or "").strip()
                for r, _, _, _, _ in _zip_file_rows
                if (r.get("path") or "").strip()
            })
            sent_status      = "RESENT_ZIP" if _any_resend else "SENT_ZIP"
            try:
                create_zip(zip_path, members, logger)
                body_lines = [""]
                for p in _paths:
                    body_lines.append(f"Path :- {p}")
                body_lines.append("")
                body = "\n".join(body_lines)
                send_email(subject, body, recipients,
                           [(zip_path, zip_name)], logger)
                logger.info("Sent zip '%s' to %s (status=%s)",
                            zip_name, recipients, sent_status)
                audit.append(_audit_record(
                    group_name, _first_row,
                    _all_src_files, _all_disp_names,
                    zip_name, _total_records, sent_status, start_dt, end_dt))
            except Exception as exc:
                logger.error("Zip send failed for %s: %s", zip_name, exc)
                audit.append(_audit_record(
                    group_name, _first_row,
                    _all_src_files, _all_disp_names,
                    zip_name, _total_records,
                    "SEND_FAILED", start_dt, end_dt, str(exc)))

        for subject, recipients, local_file, display_name, record_count, row, is_resend_of_delivered in standalone:
            resolved_src = os.path.basename(local_file)
            sent_status  = "RESENT" if is_resend_of_delivered else "SENT"
            file_path    = (row.get("path") or "").strip()
            try:
                body_lines = [""]
                if file_path:
                    body_lines.append(f"Path :- {file_path}")
                body_lines.append("")
                body = "\n".join(body_lines)
                send_email(subject, body, recipients,
                           [(local_file, display_name)], logger)
                logger.info("Sent '%s' to %s (status=%s)",
                            display_name, recipients, sent_status)
                audit.append(_audit_record(
                    group_name, row,
                    resolved_src, display_name, "", record_count, sent_status, start_dt, end_dt))
            except Exception as exc:
                logger.error("Send failed for %s: %s", display_name, exc)
                audit.append(_audit_record(
                    group_name, row,
                    resolved_src, display_name, "", record_count,
                    "SEND_FAILED", start_dt, end_dt, str(exc)))

    logger.info("process_rows: %d audit record(s) to write.", len(audit))
    write_audit(spark, audit, audit_full_name, logger)


def main() -> None:
    sys.argv[1:] = _normalise_args(sys.argv[1:])

    _env_default = (os.getenv("env") or os.getenv("ENV") or "").strip().lower()

    parser = argparse.ArgumentParser(
        description="Group-aware email sender -- single codebase for all environments."
    )
    parser.add_argument(
        "--env",
        default=_env_default or None,
        required=not bool(_env_default),
        help=(
            "Deployment environment (e.g. uat, prod). The Hive database is "
            f"derived from the first letter of --env, e.g. '_{DB_NAME_SUFFIX}'."
        ),
    )
    parser.add_argument("--group-name", default="",
                        help="Process all config rows for this group_name.")
    parser.add_argument("--file-name",  default="",
                        help="Process a single config row by extract_file_name.")
    parser.add_argument("--start-dt",   default="",
                        help="Start date YYYYMMDD (or YYYY-MM-DD, auto-normalised).")
    parser.add_argument("--end-dt",     default="",
                        help="End date YYYYMMDD (or YYYY-MM-DD, auto-normalised).")
    parser.add_argument("--resend-flag", default="N",
                        help="Y = resend regardless of prior delivery (RESENT/RESENT_ZIP). "
                             "N = skip already-delivered files (ALREADY_DELIVERED). Default N.")
    parser.add_argument("--execution-flag", default="Y",
                        help="Y = run normally (default). N = true no-op: no config read, "
                             "no email sent, no audit row written.")
    args = parser.parse_args()

    logger = setup_logging()

    execution_flag = _as_bool(args.execution_flag, default=True)
    logger.info("execution_flag='%s' (%s)", args.execution_flag,
                "Y" if execution_flag else "N")

    spark = (SparkSession.builder
             .appName("email_attachment")
             .enableHiveSupport()
             .getOrCreate())

    if not execution_flag:
        logger.info(
            "execution_flag=N -- skipping run entirely. No config table read, "
            "no email sent, no audit row written. Stopping SparkSession and "
            "exiting with code 0."
        )
        spark.stop()
        sys.exit(0)

    if not args.group_name and not args.file_name:
        parser.error("Provide either --group-name or --file-name.")

    resend_flag = _as_bool(args.resend_flag, default=False)

    db               = resolve_db(args.env)
    config_full_name = f"{db}.{CONFIG_TABLE_NAME}"
    audit_full_name  = f"{db}.{AUDIT_TABLE_NAME}"

    logger.info("env='%s'  ->  database='%s'", args.env, db)
    logger.info("Config : %s", config_full_name)
    logger.info("Audit  : %s", audit_full_name)
    logger.info("resend_flag='%s' (%s)", args.resend_flag, "Y" if resend_flag else "N")

    rows = load_rows(spark, config_full_name, group_name=args.group_name)

    if args.group_name:
        selected = rows_for_group(rows, args.group_name)
        logger.info("Processing group '%s'  (%d file(s))",
                    args.group_name, len(selected))
        process_rows(spark, selected, args.group_name,
                     args.start_dt, args.end_dt, audit_full_name, logger,
                     resend_flag=resend_flag)
    else:
        row = row_for_file(rows, args.file_name)
        process_rows(spark, [row],
                     (row.get("group_name") or "").strip(),
                     args.start_dt, args.end_dt, audit_full_name, logger,
                     resend_flag=resend_flag)

    logger.info("Completed.")
    spark.stop()


if __name__ == "__main__":
    main()