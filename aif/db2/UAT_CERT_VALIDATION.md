# UAT Db2 SSL Certificate/Truststore Validation Strategy

## Trust model in config

All UAT Db2 connections live in `conf/uat/gi/connection_*.yaml` and
`conf/uat/itmp/connection_fsi.yaml` (plus `db2_export/conf/uat/gi/connection_dwh*.yaml`).
None of these files embed a certificate — each references SSL indirectly via:

| Field | Meaning |
|---|---|
| `truststore_file_name` | JKS truststore the JVM uses to validate the Db2 server's cert during the JDBC SSL handshake |
| `truststore_credential_file` | JCEKS credential store holding the truststore's password |
| `truststore_db_pwd` | Alias used to look up that password inside the JCEKS store |

**18 of 21 UAT connection files share one truststore**, `idpssltruststore_uat1.jks`
(via alias `idpssltruststore_uat1.password.alias`). So in UAT, one shared truststore
validates 14 distinct host:port pairs across `gi` and `itmp` — it is **not** one cert
per database.

**3 files have no truststore configured**, i.e. connect without cert validation:

| File | Host:port |
|---|---|
| `connection_api.yaml` | *(blank — not a real connection)* |
| `connection_aura.yaml` | `auaal0375:50102` |
| `connection_wsp.yaml` | `auaal1383:50201` |

`aura` and `wsp` are a genuine gap — flag with the platform/security team; don't treat
as validated just because they're "working."

### HDFS → ABFS migration note

The yaml files still read `truststore_credential_file: jceks://hdfs/data/shared/uat/gi/...`.
UAT's JCEKS credential stores have **already migrated to
`abfs://storagefs@idpdluat1.dfs.core.windows.net`** — so these yaml values are stale
relative to the live path. This is a config drift to raise with the owning team, not
something to silently work around: if the app still resolves credentials correctly,
there is likely an env override elsewhere; if not, this is a live bug. `validate_uat_certs.sh`
below flags any UAT connection file whose credential URI is still `hdfs://` for this reason.

## Validation steps

### Step 1 — Validate the truststore itself

Run on a host where the `.jks` is deployed (e.g. edge node):

```bash
keytool -list -v -keystore idpssltruststore_uat1.jks -storepass "$TRUSTSTORE_PASSWORD"
```

Check: no entries expired (`Valid from ... until`), issuer is an expected internal CA,
no unexpected self-signed entries.

### Step 2 — Resolve the truststore password from the JCEKS store

The password is not stored in plaintext anywhere; it's resolved via the Hadoop
credential provider API, same as `aif_utils.get_truststore_password` does at runtime:

```bash
hadoop credential list -provider jceks://abfs@storagefs@idpdluat1.dfs.core.windows.net/data/shared/uat/gi/idpssltruststore_uat1.password.jceks
```

Requires the Hadoop `abfs` connector to have valid Azure auth (storage account key or
OAuth/managed identity) configured in `core-site.xml` wherever this runs. Confirm the
exact sub-path under the container with the migration script/owning team — it does not
necessarily mirror the old HDFS path 1:1.

### Step 3 — Validate each live Db2 host's presented certificate

For every distinct UAT host:port pair:

```bash
openssl s_client -connect <db_host>:<port> -showcerts </dev/null 2>/dev/null \
  | openssl x509 -noout -dates -subject -issuer
```

Check: not expired, subject/SAN matches `db_host` from the yaml, issuer matches what's
trusted inside `idpssltruststore_uat1.jks`.

### Step 4 — Cross-check "same vs different cert per database"

Since config shows one shared truststore, Step 3 should show all 14 hosts' certs
chaining to the *same* trusted CA/root inside that truststore. Flag any host whose
issuer does NOT match — that indicates a host serving a cert the shared truststore
wasn't built to trust, a real risk since one truststore spans `gi` and `itmp` hosts.

### Step 5 — Flag no-SSL connections

`connection_aura.yaml` (`auaal0375:50102`) and `connection_wsp.yaml`
(`auaal1383:50201`) have no truststore config at all. Confirm with the
platform/security team whether that's intentional before accepting it as-is.

## Running the automated check

See `scripts/validate_uat_certs.sh` for a script that automates Steps 3–5 (live cert
checks per host, migration-lag flagging) and optionally Step 1 (truststore contents,
if you supply a local copy of the `.jks`).

```bash
./scripts/validate_uat_certs.sh
./scripts/validate_uat_certs.sh /path/to/idpssltruststore_uat1.jks "$TRUSTSTORE_PASSWORD"
```
