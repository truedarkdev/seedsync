# Installation

Install SeedSync on the machine that will store your downloads. SeedSync connects to the remote Linux server over SSH and copies a small scanner there. You only need to run SeedSync locally.

**Already running v0.8.6?** Read the [upgrade and recovery guide](upgrade.md) before changing images.

Keep first-time setup on a trusted network. The first browser to complete the claim becomes the administrator. Open SeedSync in your own browser and complete that step before exposing the service to other clients.

## Requirements

### Remote Server

Requirements for the remote server are:

* Linux-based system (64-bit)
* SSH access
* Optional: FTPS access if you explicitly select FTPS for bulk transfers

### Local Machine

The following table describes the installation method supported for each platform.

|  | Docker Image | Deb Package |
| ------------ | :-------------: | :------------: |
| Linux/Ubuntu 64-bit | &#9989;️  | &#9989; |
| Raspberry Pi (v2, v3, v4) | &#9989;  | |
| Windows | &#9989;  | |
| macOS | &#9989;  | |

Select the section for your platform:

* [Docker Image (Linux/Ubuntu, Raspberry Pi) ](#install-docker)
* [Docker Image (Windows)](#install-windows)
* [Deb Package (Linux/Ubuntu)](#install-ubuntu)


## <a name="install-docker"></a> Docker Image (Linux/Ubuntu, Raspberry Pi)

1. Run the docker image with the following command:

        :::bash
        docker run \
           -p 127.0.0.1:8800:8800 \
           [-v <downloads directory>:/downloads] \
           [-v <additional directory>:/data/root-a] \
           -v <config directory>:/config \
           truedarkdev/seedsync:latest

    where

    * `<downloads directory>` is the backward-compatible single-root location used by the default `/downloads` setting
    * `<additional directory>` is any additional local or network-backed host location exposed at an absolute container path of your choice; add one bind for each distinct root
    * `<config directory>` refers to the location on host machine where config files will be placed
    * any host directories you mount must already exist

    For new deployments, `/config` must be a real POSIX directory owned by root or the configured `PUID`, with no group or other write bits, and end with mode `0700`. The root-start entrypoint rejects any other initial owner or group/other-writable root before reading or mutating its tree; repair it first with `sudo chmod go-w <config directory>` and `sudo chown <PUID>:<PGID> <config directory>`, or use a Docker named volume. It automatically prepares admitted roots only on `ext2`, `ext3`, `ext4`, `xfs`, `btrfs`, `zfs`, `tmpfs`, or `overlay`, then verifies them before starting SeedSync. Configuration entries must not be symlinks, nested mounts, or hard-linked regular files. Safe startup assumes exclusive use: no concurrent same-UID writer and no retained write-capable file descriptor. Do not use Windows shared folders, WSL DrvFS/9p/V9FS, CIFS/SMB, NFS, virtiofs, or VirtualBox shared folders for `/config`; those paths cannot satisfy the owner-private migration and lock contract. This restriction does not change normal `/downloads` or `/mounts` permissions.

    By default SeedSync runs its application process as `PUID=1000` and
    `PGID=1000`. To use another principal in a new deployment, set
    `-e PUID=<uid> -e PGID=<gid>` and let the entrypoint start as root.

    Existing Unraid-style deployments that already set Docker's `--user`
    option are detected automatically. In this legacy compatibility mode,
    SeedSync derives the current UID/GID instead of trying to modify users or
    drop privileges. It accepts an existing Unraid `fuse.shfs` `/config` bind
    only when the root and every entry already have exactly that UID/GID, and
    then narrows the root to mode `0700`. Symlinks, nested mounts, hard-linked
    files, owner mismatches, and conflicting `PUID`/`PGID` values still abort
    startup. If the image has no account for that numeric UID, the entrypoint
    provides a private identity for OpenSSH. This compatibility path supports
    image-only upgrades. Use the root-start `PUID`/`PGID` model for new deployments.

    Only trusted administrators should control the Docker daemon. During
    startup, keep other processes from writing to the configuration directory
    or holding it open for writing, including processes running as the same user.

    If you need different container file permissions, set `UMASK` to an octal value such as `002` before starting Docker. Invalid values abort startup. The container runs with the configured primary `PUID`/`PGID` only, so it does not retain supplementary groups; mounted paths should be writable by that UID/GID. Container-path prefixes are not special: SeedSync validates the roots actually used by enabled path pairs and active staging/extraction settings. You may omit an explicit `/downloads` bind after enabled path pairs use other mounted roots; disabled historical pairs do not require their old roots. Original deployments can keep `/downloads` unchanged.

    If you receive errors related to locale when connecting to the remote server, then also include
    the following options.

    ```
    -e LC_ALL=en_US.UTF-8
    -e LANG=en_US.UTF-8
    ```

2. Access application GUI by going to [http://localhost:8800](http://localhost:8800) in your browser.

3. Go to the Settings page and fill out the required information.
   Under the Local Directory setting, enter `/downloads` for the backward-compatible single-root setup, or configure enabled path pairs with the exact absolute container paths you mounted (for example, `/data/root-a`).
   SFTP is the default transfer protocol. To opt in to FTPS for bulk transfers, keep SSH configured for file discovery, then set the Transfer Protocol and Remote FTP Port for your server. FTPS certificate verification is enabled by default; disable it only for self-signed or legacy servers.

4. **While password-based login is supported, key-based authentication is highly recommended!**
   See the [Key-Based Authentication Setup](#key-auth) section for details.


## <a name="install-windows"></a> Docker Image (Windows)

SeedSync supports Windows via the Docker container.

The `/config` mount must be a Docker named volume or other Linux-managed POSIX
storage. Windows shared folders and WSL DrvFS paths are not supported for this
security-sensitive mount because they cannot prove its owner-private `0700`
contract. Use the tracked Windows Compose override below; it replaces only the
`/config` mount with the stable `seedsync-local-config` named volume.
`/downloads` and `/mounts` retain their ordinary shared-path behavior.

1. Install Docker on Windows.

   1. [Docker for Windows](https://www.docker.com/docker-windows) if you have Windows 10 Pro or above

   2. [Docker Toolbox](https://docs.docker.com/toolbox/toolbox_install_windows/) if you have Windows 10 Home or below

2. Make sure you can successfully run the [Hello World](https://docs.docker.com/get-started/#test-docker-installation) app in Docker.

3. From this repository, start the local Docker app with Docker Compose:

        :::powershell
        docker compose -f compose.local.yml -f compose.windows.yml up -d --build seedsync

    This starts the repo-owned local Docker path and binds the web UI to
    `http://localhost:8800`. The normal app opens an eight-hour first-run
    browser claim window; first-run migration time does not use that window.
    Browser claiming is reachable from any client while that window is open;
    normal API-key and browser-session authentication applies afterward.
    The deadline uses the host clock, so keep the host time correct; an
    invalid retained claim-window record closes browser claiming safely.

    Verify that the effective configuration uses the named volume before
    starting or migrating data:

        :::powershell
        docker compose -f compose.local.yml -f compose.windows.yml config

    The `seedsync` service must show `seedsync-local-config` mounted at
    `/config`. If `./build/docker-local/config` already contains SeedSync data,
    stop the old deployment and copy it to the named volume using a deliberate
    backup/migration procedure; SeedSync never copies or deletes that bind path
    automatically.

    If you need different container file permissions, set `UMASK` to an octal value such as `002` in the Compose environment before starting the container. Invalid values abort startup. The container runs with the configured primary `PUID`/`PGID` only, so it does not retain supplementary groups; mounted paths should be writable by that UID/GID. For the security-sensitive `/config` root, use the documented named volume; Windows shared folders and WSL DrvFS do not support the required owner-private `0700` contract.

4. Open [http://localhost:8800](http://localhost:8800) in your browser. On a
   fresh installation, SeedSync redirects to the temporary first-run claim
   page. Claim the browser within the displayed eight-hour window to create the first administrator key and continue
   into the application. No proxy address or configuration-file edit is
   required. Keep the unfinished setup on a trusted network because the first
   client that submits the claim becomes the initial administrator.

5. Verify that the normal SeedSync application loads after the claim.

6. Go to the Settings page and fill out the required information.
   Under the Local Directory setting, enter `/downloads` for the backward-compatible single-root setup, or configure enabled path pairs with the exact absolute container paths you mounted (for example, `/data/root-a`). Container-path prefixes are not special.
   SFTP is the default transfer protocol. To opt in to FTPS for bulk transfers, keep SSH configured for file discovery, then set the Transfer Protocol and Remote FTP Port for your server. FTPS certificate verification is enabled by default; disable it only for self-signed or legacy servers.

7. **While password-based login is supported, key-based authentication is highly recommended!**
   See the [Key-Based Authentication Setup](#key-auth) section for details.


## Post-Install Setup

SeedSync's web-based GUI can be accessed at [http://localhost:8800](http://localhost:8800).
Or in case of docker, whatever host port you specified in the `-p <port>:8800` option.

The example above publishes the port on the local machine only. To connect
from another device, use a trusted network or proxy that can reach the
service. After setup, the default configuration requires an authenticated
browser session or a valid API key. Browser changes also require the same origin.

If you use a reverse proxy, overwrite any client-supplied `X-Forwarded-Host`
and `X-Forwarded-Proto` headers. HTTPS-proxied sessions use `Secure` cookies.
Plain HTTP is supported on trusted local networks. The [migration page](upgrade.md#connection-and-proxy-settings)
uses different origin checks.

### Fully open browser-auth compatibility mode

For a legacy deployment that already relies on a trusted network or reverse
proxy, set General `disable_browser_auth = True` or Docker
`SEEDSYNC_DISABLE_BROWSER_AUTH=1` (only `0` and `1` are accepted). This removes
browser/API-key authentication from the ordinary UI and every `/server` route:
anyone with network reach can administer API keys, read historical logs and
diagnostics, consume notifications and admin streams, and request migration
recovery. Invalid or revoked credentials do not restrict access in this mode.
Use network/proxy isolation as the access control boundary. Endpoint input
validation, destructive confirmations/attestations, and migration eligibility
guards still apply. Unsafe requests that include browser-origin signals also
retain the existing cross-origin guard; direct clients without those signals
remain supported. Omit the variable or set it to `0` to restore browser
authentication.

### <a name="key-auth"></a> Password-less/Key-based Authentication Setup

Password-based access to your remote server is highly unsecure.
It is strongly recommended that you set up key-based authentication.

1. You will need to generate a public-private key pair.
   Here is a [simple tutorial](https://www.tecmint.com/ssh-passwordless-login-using-ssh-keygen-in-5-easy-steps/)
   that walks you through this process.

    !!! note
        Make sure the access is set up for the user under which SeedSync is running.

    !!! note
        If you're using docker, also see the [Using SSH Keys with Docker](#keys-inside-docker) section.


2. Before continuing, verify the password-less access by SSH'ing into your remote server in a terminal:

        :::bash
        ssh <remote user>@<remote server>

    You should be able to log in to the remote server without being prompted for a password


3. Update the settings

    1. Access the web GUI and choose the Settings page from the menu.
   2. If you are staying on SFTP, you can leave the "Server Password" field blank when using key-based authentication.
   3. Select "Use password-less key-based authentication".
   4. Restart SeedSync

   If you also select FTPS as the Transfer Protocol, the Server Password field is used for the FTPS transfer login even when SSH file discovery uses a key, so FTPS still requires a transfer password.


### <a name="keys-inside-docker"></a> Using SSH Keys with Docker

1. Generate a SSH private/public key pair if you haven't already.
   Here is a [simple tutorial](https://www.tecmint.com/ssh-passwordless-login-using-ssh-keygen-in-5-easy-steps/)
   that walks you through this process.

2. Include the following option with your docker command:

        :::bash
        -v <path to .ssh directory>:/home/seedsync/.ssh

    Most commonly this should be:

        :::bash
        -v ~/.ssh:/home/seedsync/.ssh:ro


!!! note
    If you are running the docker guest with a non-standard user using the `--user` option,
    then you must make sure that your `.ssh` directory is also readable by that user.


## <a name="install-ubuntu"></a> Deb Package (Linux/Ubuntu)

GitHub Releases include release notes and Docker image details. SeedSync does
not currently publish Debian packages. For a published build, use the
[Docker image](#install-docker).

1. If you built a Debian package locally, open the directory containing it.

2. Install the package and its dependencies. Replace `seedsync.deb` with your package filename.

        :::bash
        sudo apt install ./seedsync.deb

3. During the first install, you will be prompted for a user name:
   ![Install prompt for username](https://raw.githubusercontent.com/truedarkdev/seedsync/master/doc/images/install_1.png)
   This is the user under which the SeedSync service will run. The transferred files will be owned by this user.
   It is recommended that you set this to your user (and NOT root).

4. After the installation is complete, verify that the application is running by going to [http://localhost:8800](http://localhost:8800) in your browser.

5. Go to the Settings page and fill out the required information.
   **While password-based login is supported, key-based authentication is highly recommended!**
   See the [Key-Based Authentication Setup](#key-auth) section for details.
