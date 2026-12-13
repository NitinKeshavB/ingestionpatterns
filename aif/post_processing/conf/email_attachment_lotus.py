import argparse
import logging
import mimetypes
import os
import platform
import sys
import tempfile
import zipfile
import csv
from datetime import datetime, timezone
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

def _normalise_args(argv: list[str]) -> list[str]:
    _flag_map: dict[str, str] = {
        "--group_name":       "--group-name",
        "--file_name":        "--file-name",
        "--start_date":       "--start-dt",
        "--start-date":       "--start-dt",
        "--start_dt":         "--start-dt",
        "--end_date":         "--end-dt",
        "--end-date":         "--end-dt",
        "--end_dt":           "--end-dt",
        "--resend_flag":      "--resend-flag",
        "--execution_flag":   "--execution-flag",
        "--config_table_db":  "--config-table-db",
        "--audit_table_db":   "--audit-table-db",
    }
    normalised: list[str] = []
    i = 0
    while i < len(argv):
        token: str = str(argv[i])
        if "=" in token and token.startswith("--"):
            flag, val = token.split("=", 1)
            flag = str(_flag_map.get(flag.lower(), flag))
            token = f"{flag}={val}"
        else:
            token = str(_flag_map.get(token.lower(), token))
        if token in ("--start-dt", "--end-dt") and i + 1 < len(argv):
            normalised.append(token)
            i += 1
            date_val: str = str(argv[i])
            if len(date_val) == 10 and date_val[4] == "-" and date_val[7] == "-":
                date_val = date_val.replace("-", "")
            normalised.append(date_val)
            i += 1
            continue
        normalised.append(token)
        i += 1
    return normalised

def resolve_db_name(db_name: str, arg_label: str, env_var: str) -> str:

    db = (db_name or "").strip()
    if not db:
        print(f"ERROR: --{arg_label} was not provided (and {env_var} OS "
              f"variable is not set). This must be the FULL Hive database "
              f"name, e.g. 'u_gi_hub_claim' or 'u_gi_mrt_ctp'. Pass it in "
              f"as an Oozie workflow parameter.")
        sys.exit(1)
    return db

def resolve_config_table_db(config_table_db: str) -> str:
    return resolve_db_name(config_table_db, "config-table-db", "CONFIG_TABLE_DB")

def resolve_audit_table_db(audit_table_db: str) -> str:
    return resolve_db_name(audit_table_db, "audit-table-db", "AUDIT_TABLE_DB")

def setup_logging() -> logging.Logger:
    logger = logging.getLogger("email_attachment_lotus")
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

def load_rows(spark: SparkSession, config_table_db: str,
              group_name: str = "") -> list:
    db = resolve_config_table_db(config_table_db)
    config_full_name = f"{db}.{CONFIG_TABLE_NAME}"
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
    requested_group = (group_name or "").strip()
    if requested_group:
        if requested_group.lower() in {g.lower() for g in loaded_groups}:
            print(f"DEBUG load_rows: requested group_name '{requested_group}' "
                  f"is present among loaded rows.")
        else:
            print(f"WARN load_rows: requested group_name '{requested_group}' "
                  f"was NOT found among loaded rows (available: {loaded_groups}). "
                  f"rows_for_group() will raise an error later if this is still "
                  f"the case after the full load.")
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

def load_delivered_filenames(spark: SparkSession, audit_table_db: str,
                             group_name: str, start_dt: str, end_dt: str,
                             logger: logging.Logger) -> set:

    db = resolve_audit_table_db(audit_table_db)
    audit_full_name = f"{db}.{AUDIT_TABLE_NAME}"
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

def create_zip(zip_path: str, members: list, logger: logging.Logger) -> None:
    logger.info("Creating zip: %s  (%d file(s))",
                os.path.basename(zip_path), len(members))
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for local_path, arc_name in members:
            zf.write(local_path, arcname=arc_name)

def _audit_record(group_name, row, source_filename, display_name, zip_name,
                  record_count, status, start_dt, end_dt, error=""):
    return {
        "group_name":               group_name or "",
        "file_name_template":       row.get("extract_file_name", "") or "",
        "resolved_source_filename": source_filename or "",
        "attachment_display_name":  display_name or "",
        "zip_name":                 zip_name or "",
        "source_type":              row.get("source_type", "") or "",
        "source_path":              row.get("source_path", "") or "",
        "recipients":               row.get("recipients", "") or "",
        "record_count":             str(record_count),
        "start_dt":                 start_dt or "",
        "end_dt":                   end_dt or "",
        "status":                   status,
        "error_message":            error,
        "sent_ts":                  datetime.now(timezone.utc),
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

def _text(row: dict, key: str) -> str:
    return (row.get(key) or "").strip()

def _body(paths: list) -> str:
    return "\n".join([""] + [f"Path :- {p}" for p in paths] + [""])

def _unique_join(values, sep: str) -> str:
    return sep.join(dict.fromkeys(v for v in values if v))

def _classify_rows(rows: list, group_name: str, start_dt: str, end_dt: str,
                   resend_flag: bool, delivered: set, tmp_dir: str,
                   audit: list, logger: logging.Logger) -> tuple:
    zip_entries = []
    standalone = []
    for row in rows:
        recipients = _text(row, "recipients")
        subject = _text(row, "subject") or f"[{row.get('extract_file_name', '')}]"
        send_if_empty = _as_bool(row.get("send_if_empty"), default=True)
        zip_flag = _as_bool(row.get("zip_flag"), default=False)
        has_header = _as_bool(row.get("is_header"), default=True)
        source_filename = resolve_filename(
            row.get("extract_file_name", ""), start_dt, end_dt)
        display_name = resolve_filename(
            _text(row, "rename_file") or row.get("extract_file_name", ""),
            start_dt, end_dt)
        zip_name = resolve_filename(_text(row, "zip_name"), start_dt, end_dt)

        def record(count, status, error=""):
            audit.append(_audit_record(
                group_name, row, source_filename, display_name, zip_name,
                count, status, start_dt, end_dt, error))

        was_delivered = source_filename in delivered
        if was_delivered and not resend_flag:
            logger.info("Skipping %s: already delivered for group='%s' "
                        "start_dt=%s end_dt=%s. (Set --resend-flag Y to override.)",
                        source_filename, group_name, start_dt, end_dt)
            record(-1, "ALREADY_DELIVERED",
                   "File already sent successfully in a previous run for "
                   "this group_name/start_dt/end_dt")
            continue
        if was_delivered:
            logger.info("resend_flag=Y for %s -- will resend and audit as "
                        "RESENT/RESENT_ZIP.", source_filename)
        if not _parse_recipients(recipients):
            logger.error("Skipping %s: no recipients configured.", source_filename)
            record(-1, "MISSING_RECIPIENTS",
                   "recipients column is empty in config table")
            continue
        try:
            local_file = fetch_file(_text(row, "source_type"),
                                    _text(row, "source_path"),
                                    source_filename, tmp_dir, logger)
        except (FileNotFoundError, ValueError) as exc:
            logger.error("Fetch failed for %s: %s", source_filename, exc)
            record(-1, "FETCH_FAILED", str(exc))
            continue
        record_count = count_data_records(local_file, has_header=has_header)
        if record_count == 0 and not send_if_empty:
            logger.info("Skipping (0 records, send_if_empty=N): %s", source_filename)
            record(0, "SKIPPED_EMPTY")
            continue
        entry = {
            "row": row,
            "local_file": local_file,
            "display_name": display_name,
            "source_filename": source_filename,
            "record_count": record_count,
            "is_resend": was_delivered and resend_flag,
            "zip_name": zip_name,
            "subject": subject,
            "recipients": _parse_recipients(recipients),
            "recipients_text": recipients,
        }
        if zip_flag and zip_name:
            zip_entries.append(entry)
        else:
            standalone.append(entry)
    return zip_entries, standalone

def _plan_zip_sends(zip_entries: list) -> list:
    """Return (zip_name, subject, entries, recipients) per email to send.

    Entries sharing zip_name and subject form one logical zip. Each recipient
    only gets the files they are configured for; recipients entitled to the
    same set of files share one email.
    """
    logical_zips = {}
    for idx, entry in enumerate(zip_entries):
        logical_zips.setdefault(
            (entry["zip_name"], entry["subject"]), []).append(idx)
    plan = []
    for (zip_name, subject), indexes in logical_zips.items():
        files_by_recipient = {}
        display_by_recipient = {}
        for idx in indexes:
            for recipient in zip_entries[idx]["recipients"]:
                key = recipient.lower()
                files_by_recipient.setdefault(key, set()).add(idx)
                display_by_recipient.setdefault(key, recipient)
        recipients_by_files = {}
        for key, files in files_by_recipient.items():
            recipients_by_files.setdefault(frozenset(files), []).append(
                display_by_recipient[key])
        for files, recipients in sorted(recipients_by_files.items(),
                                        key=lambda item: min(item[0])):
            plan.append((zip_name, subject,
                         [zip_entries[i] for i in sorted(files)], recipients))
    return plan

def _send_zip_groups(zip_entries: list, group_name: str, start_dt: str,
                     end_dt: str, tmp_dir: str, audit: list,
                     logger: logging.Logger) -> None:
    for number, (zip_name, subject, entries, recipient_list) in enumerate(
            _plan_zip_sends(zip_entries), 1):
        recipients = ";".join(recipient_list)
        rows = [e["row"] for e in entries]
        audit_row = {
            "extract_file_name": ", ".join(_text(r, "extract_file_name") for r in rows),
            "source_type": _unique_join((_text(r, "source_type") for r in rows), ";"),
            "source_path": _unique_join((_text(r, "source_path") for r in rows), ";"),
            "recipients": recipients,
        }
        source_files = ", ".join(e["source_filename"] for e in entries)
        display_names = ", ".join(e["display_name"] for e in entries)
        total_records = sum(max(e["record_count"], 0) for e in entries)
        status = "RESENT_ZIP" if any(e["is_resend"] for e in entries) else "SENT_ZIP"
        zip_dir = os.path.join(tmp_dir, f"zip_{number}")
        os.makedirs(zip_dir, exist_ok=True)
        zip_path = os.path.join(zip_dir, zip_name)
        error = ""
        try:
            create_zip(zip_path,
                       [(e["local_file"], e["display_name"]) for e in entries],
                       logger)
            paths = sorted({_text(r, "path") for r in rows if _text(r, "path")})
            send_email(subject, _body(paths), recipients,
                       [(zip_path, zip_name)], logger)
            logger.info("Sent zip '%s' (%d file(s)) to %s (status=%s)",
                        zip_name, len(entries), recipients, status)
        except Exception as exc:
            logger.error("Zip send failed for %s: %s", zip_name, exc)
            status, error = "SEND_FAILED", str(exc)
        audit.append(_audit_record(
            group_name, audit_row, source_files, display_names, zip_name,
            total_records, status, start_dt, end_dt, error))

def _send_standalone(standalone: list, group_name: str, start_dt: str,
                     end_dt: str, audit: list, logger: logging.Logger) -> None:
    for entry in standalone:
        row = entry["row"]
        display_name = entry["display_name"]
        status = "RESENT" if entry["is_resend"] else "SENT"
        error = ""
        try:
            path = _text(row, "path")
            send_email(entry["subject"], _body([path] if path else []),
                       entry["recipients_text"],
                       [(entry["local_file"], display_name)], logger)
            logger.info("Sent '%s' to %s (status=%s)",
                        display_name, entry["recipients_text"], status)
        except Exception as exc:
            logger.error("Send failed for %s: %s", display_name, exc)
            status, error = "SEND_FAILED", str(exc)
        audit.append(_audit_record(
            group_name, row, os.path.basename(entry["local_file"]),
            display_name, "", entry["record_count"], status,
            start_dt, end_dt, error))

def process_rows(spark: SparkSession, rows: list, group_name: str,
                 start_dt: str, end_dt: str, config_table_db: str,
                 audit_table_db: str, logger: logging.Logger,
                 resend_flag: bool = False) -> None:
    config_full_name = f"{resolve_config_table_db(config_table_db)}.{CONFIG_TABLE_NAME}"
    audit_full_name = f"{resolve_audit_table_db(audit_table_db)}.{AUDIT_TABLE_NAME}"
    logger.info("process_rows: source config table=%s | target audit table=%s",
                config_full_name, audit_full_name)
    logger.info("resend_flag=%s", "Y" if resend_flag else "N")
    delivered = load_delivered_filenames(
        spark, audit_table_db, group_name, start_dt, end_dt, logger)
    audit = []
    with tempfile.TemporaryDirectory() as tmp_dir:
        zip_entries, standalone = _classify_rows(
            rows, group_name, start_dt, end_dt, resend_flag, delivered,
            tmp_dir, audit, logger)
        _send_zip_groups(zip_entries, group_name, start_dt, end_dt,
                         tmp_dir, audit, logger)
        _send_standalone(standalone, group_name, start_dt, end_dt, audit, logger)
    logger.info("process_rows: %d audit record(s) to write.", len(audit))
    write_audit(spark, audit, audit_full_name, logger)

def main() -> None:
    sys.argv[1:] = _normalise_args(sys.argv[1:])
    _env_default        = (os.getenv("env") or os.getenv("ENV") or "").strip().lower()
    _config_db_default  = os.getenv("CONFIG_TABLE_DB", "").strip()
    _audit_db_default   = os.getenv("AUDIT_TABLE_DB", "").strip()
    parser = argparse.ArgumentParser(
        description="Group-aware email sender -- single codebase for all environments."
    )
    parser.add_argument(
        "--env",
        default=_env_default,
        help=(
            "Deployment environment label (e.g. uat, prod). Kept for "
            "logging/context only -- it does NOT drive any database "
            "resolution. The config/audit databases come solely from "
            "--config-table-db / --audit-table-db."
        ),
    )
    parser.add_argument(
        "--config-table-db",
        default=_config_db_default,
        help=(
            "REQUIRED. The FULL Hive database name holding the config "
            "table (extracts_email_config) -- the HUB database, e.g. "
            "'u_gi_hub_claim'. Supplied via the Oozie workflow parameter "
            "config_table_db, or the CONFIG_TABLE_DB OS environment variable."
        ),
    )
    parser.add_argument(
        "--audit-table-db",
        default=_audit_db_default,
        help=(
            "REQUIRED. The FULL Hive database name holding the audit "
            "table (extracts_email_audit) -- the MART database, e.g. "
            "'u_gi_mrt_ctp'. Supplied via the Oozie workflow parameter "
            "audit_table_db, or the AUDIT_TABLE_DB OS environment variable."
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
    if not args.env:
        parser.error("--env is required (or set the 'env'/'ENV' OS variable).")
    if not args.config_table_db:
        parser.error("--config-table-db is required (or set the CONFIG_TABLE_DB OS variable).")
    if not args.audit_table_db:
        parser.error("--audit-table-db is required (or set the AUDIT_TABLE_DB OS variable).")
    logger = setup_logging()
    execution_flag = _as_bool(args.execution_flag, default=True)
    logger.info("execution_flag='%s' (%s)", args.execution_flag,
                "Y" if execution_flag else "N")
    spark = (SparkSession.builder
             .appName("email_attachment_lotus")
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
    config_table_db_name = resolve_config_table_db(args.config_table_db)
    audit_table_db_name  = resolve_audit_table_db(args.audit_table_db)
    config_full_name = f"{config_table_db_name}.{CONFIG_TABLE_NAME}"
    audit_full_name  = f"{audit_table_db_name}.{AUDIT_TABLE_NAME}"
    logger.info("env='%s'  config_table_db='%s'  audit_table_db='%s'",
                args.env, config_table_db_name, audit_table_db_name)
    logger.info("Config : %s", config_full_name)
    logger.info("Audit  : %s", audit_full_name)
    logger.info("resend_flag='%s' (%s)", args.resend_flag, "Y" if resend_flag else "N")
    rows = load_rows(spark, args.config_table_db, group_name=args.group_name)
    if args.group_name:
        selected = rows_for_group(rows, args.group_name)
        logger.info("Processing group '%s'  (%d file(s))",
                    args.group_name, len(selected))
        process_rows(spark, selected, args.group_name,
                     args.start_dt, args.end_dt,
                     args.config_table_db, args.audit_table_db, logger,
                     resend_flag=resend_flag)
    else:
        row = row_for_file(rows, args.file_name)
        process_rows(spark, [row],
                     (row.get("group_name") or "").strip(),
                     args.start_dt, args.end_dt,
                     args.config_table_db, args.audit_table_db, logger,
                     resend_flag=resend_flag)
    logger.info("Completed.")
    spark.stop()

if __name__ == "__main__":
    main()