# Connection specs

How a source names a Unity Catalog connection, and how the password or PEM stays in Azure Key Vault.

`generate framework_spec_examples/connections` loads every folder under `sources/`. Each field in those files is commented with what it is and which values it allows. A source under `ingestion/` that omits `fetch` still reads the raw volume.

| You have | Copy |
| --- | --- |
| Files already in the raw volume | [ingestion/sources/billing](../ingestion/sources/billing/source.yaml) or [policies](../ingestion/sources/policies/source.yaml). No `fetch`. |
| SFTP, files copied into that volume, then bronze | [sources/sftp_demo](sources/sftp_demo/source.yaml) |
| SharePoint, files copied into that volume, then bronze | [sources/sharepoint_demo](sources/sharepoint_demo/source.yaml) |
| Database already in a foreign catalog, straight to bronze | [ingestion/sources/claims_db](../ingestion/sources/claims_db/source.yaml) or [erp](../ingestion/sources/erp/source.yaml). No `fetch`, no volume. |
| SQL Server through Lakeflow Connect | [sources/sqlserver_demo](sources/sqlserver_demo/source.yaml) |
| Azure SQL through Lakeflow Connect | [sources/azure_sql_demo](sources/azure_sql_demo/source.yaml) |
| PostgreSQL through Lakeflow Connect | [sources/postgresql_demo](sources/postgresql_demo/source.yaml) |
| MySQL through Lakeflow Connect. No `fetch.database` | [sources/mysql_demo](sources/mysql_demo/source.yaml) |
| Oracle through Lakeflow Connect | [sources/oracle_demo](sources/oracle_demo/source.yaml) |
| DB2 through JDBC. The driver and jar name are known | [sources/db2_demo](sources/db2_demo/source.yaml) |
| Any other database Lakeflow Connect does not cover, through JDBC | [sources/jdbc_demo](sources/jdbc_demo/source.yaml) |

A database never lands in a volume. The source table is read into the bronze table. A volume is only for files.

A file fetch copies the source file unchanged. The file in the volume is the same format the table already names under `source.format`: a csv stays a csv, an excel file stays an excel file, a zip stays a zip. The fetch does not parse the file into a table and does not convert it. Bronze then reads that file the same way it reads a file that was already in the volume.

## Key Vault

The secret value lives in Azure Key Vault. A Databricks secret scope is backed by that vault. The spec names the scope and the key. It never contains the password, the PEM, or a certificate.

1. Put the value in Key Vault. The name is the key you will write in the spec, for example `billing-sftp-pem`.
2. Create a Unity Catalog connection. Where it asks for a password or a private key, write `secret('<scope>', '<key>')`. The scope is the Databricks scope backed by the vault, for example `aal-fdh`. Dev and prod use different scopes.
3. In `source.yaml`, set `connection_name` to that connection, and `secrets.keys` to the same key names. Do not paste the `secret(...)` result, and do not paste a block that starts with `BEGIN `.

Generated YAML may repeat `secret('<scope>', '<key>')`. It must not contain the value.

## SFTP connection

Created once, then named from the spec. PEM is the recommended auth. The host, port, user, and server fingerprint are not secrets. The user name, private key, and passphrase are.

```sql
CREATE CONNECTION billing_sftp
TYPE sftp
OPTIONS (
  host 'sftp.example.com',
  port '22',
  user secret('aal-fdh', 'billing-sftp-user'),
  pem_private_key secret('aal-fdh', 'billing-sftp-pem'),
  pem_key_passphrase secret('aal-fdh', 'billing-sftp-passphrase'),
  key_fingerprint 'SHA256:...'
);
```

Password auth uses `password secret('aal-fdh', 'billing-sftp-password')` instead of the PEM keys. The spec then names `password` under `secrets.keys` and leaves the PEM keys out.

The bronze pipeline does not open `sftp://`. The fetch copies each file into `raw_volume` in the format it had on the server. Bronze reads that volume, including zip and acknowledgement rules. The table's `source.format` is that format.

## SharePoint connection

Create the connection in Catalog Explorer (OAuth). The spec names `connection_name` and the site `url`. It does not name a password. If the wizard asks for a client secret, that value is `secret('<scope>', '<key>')` on the connection, and the spec records the key name only.

## Database connection

Lakeflow Connect (SQL Server, Azure SQL, PostgreSQL, MySQL, Oracle) uses one Unity Catalog connection. Put the database password in Key Vault and reference it on the connection as `secret('<scope>', '<key>')`. The spec names `connection_name`, `watermark_column` (one column), and that key. The generated pipeline sends that column as `cursor_columns`, which is the field Lakeflow Connect reads. Rows go to the bronze table. There is no raw volume and no landing schema.

JDBC is for every database Lakeflow Connect does not cover. DB2 is `connector: db2` and uses `com.ibm.db2.jcc.DB2Driver` at `/Volumes/<catalog>/framework_meta/drivers/db2-jcc.jar`. Any other engine is `connector: jdbc` with `engine`, `driver_class`, and `jar`. The jar file name is installed on that same drivers volume and is not committed. The password is the same Key Vault pattern. A read with no `watermark_column` is refused. That column is the watermark, taken from `max` of it on the bronze table. The source row, the job, the read, and the bronze table in `framework_meta` all record the same column. Rows go to the bronze table.
