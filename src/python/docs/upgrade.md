# Upgrade from SeedSync v0.8.6

For a new setup, follow the [installation guide](install.md). If you already have a v0.8.6 configuration, start here.

## Before you start

1. Stop every SeedSync instance that uses this configuration directory. Save a separate copy of the configuration.
2. Keep the existing paths. In Docker, reuse the same `/config` volume or directory and check its [storage and permission requirements](install.md#install-docker).
3. **Keep the service on a trusted network until you finish setup.** Anyone who can reach the setup pages may be able to start migration or claim administrator access.

## Migrate in the browser

1. Start the new version and open SeedSync. If your configuration needs migration, SeedSync opens `/migration` and pauses normal startup. Transfers, queue commands, ordinary APIs, settings changes and background workers stay unavailable.
2. Review the migration details. If SeedSync recognizes the source, tick the confirmation box and choose **Start migration**. SeedSync creates and verifies a private backup before changing the configuration. Only one migration can run at a time.
3. Wait for the completion screen. Choose **Continue to SeedSync** to resume normal startup, then follow the instructions to claim your browser. The first successful claim creates the administrator key and closes the claim window.
4. Check your paths and queue in the [dashboard](usage.md#dashboard). Keep the migration backup and completion receipt together in the configuration directory.

### Connection and proxy settings

SeedSync uses the legacy `[Web]` port from `settings.cfg` if it is between 1 and 65535. Otherwise it uses port 8800. If you used a custom port in Docker, publish that same container port.

Direct and package launches bind the migration page to `127.0.0.1` unless you supply `--web-bind-host`. Docker uses `SEEDSYNC_WEB_BIND_HOST`. You can use any valid hostname or IP address that reaches the configured address. SeedSync rejects malformed host headers.

The migration page has no sign-in. It ignores `X-Forwarded-*` headers. A browser request that changes state must have an `Origin` matching the scheme, host and effective port seen directly by the application. Start also requires a per-process CSRF token. These checks do not restrict access to trusted hosts or prevent DNS rebinding. If a proxy changes the origin, use a direct connection on a trusted network for migration.

### What the backup covers

SeedSync stores a verified snapshot under `migration-backups`. It includes regular files and directories throughout the configuration directory, including hidden and unrecognized entries. It rejects symbolic links, hard links, reparse points, nested mounts and special files. Downloads, staging, mounted libraries and SSH files in the runtime home stay separate and unchanged.

Current SeedSync versions hold an exclusive lock on the configuration directory while running, backing up or restoring. Legacy v0.8.6 instances and other processes that ignore this lock cannot be detected through it. Keep them stopped. Use the same operating system account for backup and restore. Changing ownership or relaxing permissions can make the backup unusable. Other programs running as that account can still access its files.

## Restore the previous configuration

**Restoring removes changes made in the configuration directory after the backup.** Save any changes you want to keep. SeedSync verifies the manifest, file contents, ownership and permissions before restoring. It retains the backup itself.

### If you can sign in

Open `/migration/recovery` directly as an administrator after the first browser claim. This page is outside the normal navigation and Settings. It offers only the backup identified by the validated completion receipt.

Confirm that no other instance is using the configuration directory and type `RESTORE`. SeedSync stops normal services, restores the configuration and returns to `/migration`. You can try the upgrade again. To go back to v0.8.6, restore the configuration **before** switching to the old image or executable.

### If normal startup is unavailable

Stop every process using this configuration directory, including older versions. Run the following command as the account that created the backup. Replace the placeholders with your configuration directory and a backup ID or absolute path directly under its `migration-backups` directory.

```text
seedsync -c <config-root> --restore-migration-backup <backup-id-or-absolute-path> --confirm-restore --confirm-stopped
```

Both confirmations are required. The command restores the configuration and exits without starting the web server or transfer workers.

## If you intentionally replaced the configuration directory

Use this separate offline procedure only if you copied the complete configuration, including the claimed migration receipt and its retained backup, to a replacement directory. Stop all instances first. Use the exact backup named in that receipt.

```text
seedsync -c <config-root> --rebind-migration-backup <exact-backup-id-or-path> --confirm-root-rebind --confirm-stopped
```

SeedSync verifies the receipt, its link to the claimed administrator account, the manifest and every backup file. It records the old and new directory identities, receipt and manifest hashes, and verified inventory in a private record. It leaves the copied files, receipt and backup intact. Downloads, staging and other application data are outside this check.

This operation is single-use. SeedSync cannot repeat it for another replacement directory, perform it in the browser or do it automatically at startup.
