# Connection specs

How a source names a Unity Catalog connection, and how the password or PEM stays in Azure Key Vault.

`generate` does not load this folder. A `fetch` block on a source under `ingestion/` is still refused. Copy the shape when that connector is registered. Until then, omit `fetch`.

| You have | Copy |
| --- | --- |
| Files already in the raw volume | [ingestion/sources/billing](../ingestion/sources/billing/source.yaml) or [policies](../ingestion/sources/policies/source.yaml). No `fetch`. |
| SFTP, files copied into that volume, then bronze | [sftp/source.yaml](sftp/source.yaml) |
| SharePoint, files copied into that volume, then bronze | [sharepoint/source.yaml](sharepoint/source.yaml) |
| Database already in a foreign catalog, straight to bronze | [ingestion/sources/claims_db](../ingestion/sources/claims_db/source.yaml) or [erp](../ingestion/sources/erp/source.yaml). No `fetch`, no volume. |
| SQL Server, Azure SQL, PostgreSQL, MySQL, or Oracle through Lakeflow Connect, straight to bronze | [sqlserver/source.yaml](sqlserver/source.yaml). Change `connector` to `azure_sql`, `postgresql`, `mysql`, or `oracle`. |
| DB2 through JDBC, straight to bronze | [db2/source.yaml](db2/source.yaml) |

A database never lands in a volume. The source table is read into the bronze table. A volume is only for files.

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

The bronze pipeline does not open `sftp://`. The fetch copies files into `raw_volume`. Bronze reads that volume, including zip and acknowledgement rules.

## SharePoint connection

Create the connection in Catalog Explorer (OAuth). The spec names `connection_name` and the site `url`. It does not name a password. If the wizard asks for a client secret, that value is `secret('<scope>', '<key>')` on the connection, and the spec records the key name only.

## Database connection

Lakeflow Connect (SQL Server, Azure SQL, PostgreSQL, MySQL, Oracle) uses one Unity Catalog connection. Put the database password in Key Vault and reference it on the connection as `secret('<scope>', '<key>')`. The spec names `connection_name`, `cursor_columns` (a list), and that key. Rows go to the bronze table. There is no raw volume and no landing schema.

DB2 is JDBC, not Lakeflow Connect. The password is the same Key Vault pattern. The driver class is `com.ibm.db2.jcc.DB2Driver`. The jar is installed at `/Volumes/<catalog>/framework_meta/drivers/db2-jcc.jar` and is not committed. A read with no `cursor_columns` is refused. Rows go to the bronze table.
