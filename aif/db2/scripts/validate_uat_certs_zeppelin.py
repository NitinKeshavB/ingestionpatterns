# Paste into a new Zeppelin notebook cell, first line `%spark.pyspark`.
# Runs on the UAT Spark driver (edge node), which has network access to the
# Db2 hosts and the hadoop/keytool/openssl CLIs — this sandbox has neither.
# Prints the report to the notebook cell output.

import subprocess
from datetime import datetime

HOSTS = {
    "aaldbuap2020.srv.allianz:55201": "connection_dwh.yaml,connection_mdm.yaml,db2_export/connection_dwh.yaml,db2_export/connection_dwh_omnia.yaml",
    "aaldbuap2020.srv.allianz:55101": "connection_rep.yaml",
    "aaldbuap2023.srv.allianz:55101": "connection_bpm.yaml,connection_pdw.yaml,connection_teamworks.yaml",
    "aaldbuap2006.srv.allianz:55101": "connection_webraters.yaml,connection_fsi.yaml(itmp)",
    "aaldbuap2001.srv.allianz:55101": "connection_iib.yaml",
    "aaldbuap2003.srv.allianz:55101": "connection_alv.yaml",
    "aaldbuap2004.srv.allianz:55101": "connection_alv_archive.yaml",
    "aaldbpap2014a.srv.allianz:55101": "connection_cep.yaml",
    "aaldbuap2014.srv.allianz:55101": "connection_cev.yaml",
    "aaldbpap2007a.srv.allianz:55101": "connection_cpm.yaml",
    "aaldbpap2008a.srv.allianz:55101": "connection_sec.yaml",
    "clubdev.corp.aal.au:448": "connection_pcs.yaml",
    "auaal0375:50102": "connection_aura.yaml (NO TRUSTSTORE)",
    "auaal1383:50201": "connection_wsp.yaml (NO TRUSTSTORE)",
}

WARN_THRESHOLD_DAYS = 30


def run(cmd):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=15).stdout
    except Exception as e:
        return ""


def check_host(hostport):
    host, port = hostport.split(":")
    cert_text = run(
        "openssl s_client -connect {}:{} -showcerts </dev/null 2>/dev/null "
        "| openssl x509 -noout -dates -subject -issuer 2>/dev/null".format(host, port)
    )
    if not cert_text.strip():
        return {"result": "FAIL", "detail": "no cert / connection failed"}

    fields = {}
    for line in cert_text.splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            fields[k.strip()] = v.strip()

    not_after = fields.get("notAfter")
    subject = fields.get("subject", "")
    issuer = fields.get("issuer", "")

    try:
        expiry = datetime.strptime(not_after, "%b %d %H:%M:%S %Y %Z")
        remaining_days = (expiry - datetime.utcnow()).days
    except Exception:
        remaining_days = None

    if remaining_days is None:
        result = "FAIL"
    elif remaining_days <= 0:
        result = "FAIL"
    elif remaining_days <= WARN_THRESHOLD_DAYS:
        result = "WARN"
    else:
        result = "PASS"

    return {
        "result": result,
        "not_after": not_after,
        "remaining_days": remaining_days,
        "subject": subject,
        "issuer": issuer,
    }


lines = []
lines.append("UAT Db2 cert validation run at {}\n".format(datetime.utcnow().isoformat()))
lines.append(
    "{:<30} {:<6} {:<8} {:<12} {}".format("HOST", "PORT", "RESULT", "DAYS LEFT", "SUBJECT / ISSUER")
)

for hostport, files in HOSTS.items():
    host, port = hostport.split(":")
    r = check_host(hostport)
    detail = r.get("detail", "subject={} issuer={}".format(r.get("subject"), r.get("issuer")))
    lines.append(
        "{:<30} {:<6} {:<8} {:<12} {} [{}]".format(
            host, port, r["result"], r.get("remaining_days", "-"), detail, files
        )
    )

# Migration-lag check: resolve truststore password via the Hadoop credential
# provider on the (already-migrated) abfs path, confirming Step 2 works from
# this session and the shared UAT truststore password is reachable.
cred_check = run(
    "hadoop credential list -provider "
    "jceks://abfs@storagefs@idpdluat1.dfs.core.windows.net/data/shared/uat/gi/idpssltruststore_uat1.password.jceks"
)
lines.append("\n== Truststore JCEKS credential resolution (abfs) ==")
lines.append(cred_check.strip() if cred_check.strip() else "FAILED to list credentials via abfs provider")

report = "\n".join(lines)
print(report)
