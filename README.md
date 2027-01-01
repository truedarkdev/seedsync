<p align="center">
  <picture>
    <source media="(max-width: 640px)" srcset="doc/images/readme/banner-mobile.png">
    <img src="doc/images/readme/banner.png" alt="SeedSync — Automatic seedbox downloads">
  </picture>
</p>

<p align="center">
  <a href="https://github.com/truedarkdev/seedsync/actions/workflows/master.yml"><img src="https://img.shields.io/github/actions/workflow/status/truedarkdev/seedsync/master.yml?branch=master" alt="Build status"></a>
  <a href="https://github.com/truedarkdev/seedsync/releases/latest"><img src="https://img.shields.io/github/v/release/truedarkdev/seedsync" alt="Latest release"></a>
  <a href="https://hub.docker.com/r/truedarkdev/seedsync"><img src="https://img.shields.io/docker/pulls/truedarkdev/seedsync?logo=docker&amp;logoColor=white&amp;label=Docker%20Hub%20pulls&amp;color=2496ED" alt="Docker Hub pulls"></a>
  <a href="LICENSE.txt"><img src="https://img.shields.io/github/license/truedarkdev/seedsync" alt="Apache 2.0 license"></a>
</p>

<p align="center">SeedSync copies files from your seedbox to your NAS or PC while you keep seeding.</p>

<p align="center">
  <strong><a href="src/python/docs/install.md">Install</a></strong> ·
  <a href="src/python/docs/usage.md">Usage guide</a> ·
  <a href="src/python/docs/upgrade.md">Upgrade</a>
</p>

<p align="center">
  <a href="doc/images/readme/desktop.png">
    <img src="doc/images/readme/desktop.png" width="100%" alt="SeedSync on desktop with four folders in the sidebar and the Films download queue open">
  </a>
</p>

<table>
  <tr>
    <td width="50%" valign="top">
      <p><strong>Multiple folders</strong></p>
      <a href="doc/images/readme/dashboard.png">
        <picture>
          <source media="(max-width: 640px)" srcset="doc/images/readme/dashboard-mobile.png">
          <img src="doc/images/readme/dashboard.png" width="100%" alt="Dashboard with separate transfer and storage totals for each folder">
        </picture>
      </a>
      <p>Download films and music to separate folders and track both on one dashboard.</p>
    </td>
    <td width="50%" valign="top">
      <p><strong>Transfer progress</strong></p>
      <a href="doc/images/readme/transfer-progress.png">
        <picture>
          <source media="(max-width: 640px)" srcset="doc/images/readme/transfer-progress-mobile.png">
          <img src="doc/images/readme/transfer-progress.png" width="100%" alt="Three downloads showing bytes transferred, speed and time remaining">
        </picture>
      </a>
      <p>Get faster, more accurate status updates as downloads start, stop and finish.</p>
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <p><strong>Bulk actions</strong></p>
      <a href="doc/images/readme/bulk-actions.png">
        <picture>
          <source media="(max-width: 640px)" srcset="doc/images/readme/bulk-actions-mobile.png">
          <img src="doc/images/readme/bulk-actions.png" width="100%" alt="Two downloads selected with the Stop button available">
        </picture>
      </a>
      <p>Queue, stop, extract or delete several files and folders at once.</p>
    </td>
    <td width="50%" valign="top">
      <p><strong>Large libraries</strong></p>
      <a href="doc/images/readme/large-library.png">
        <picture>
          <source media="(max-width: 640px)" srcset="doc/images/readme/large-library-mobile.png">
          <img src="doc/images/readme/large-library-detail.png" width="100%" alt="The Music library with 24,680 files, showing page 2 of 247 at 100 files per page">
        </picture>
      </a>
      <p>Search and sort tens of thousands of files. Browse the full list or one page at a time.</p>
    </td>
  </tr>
</table>

## What’s new in SeedSync 1.x

This fork builds on [Inderpreet Singh’s original SeedSync](https://github.com/ipsingh06/seedsync). Both versions support parallel downloads, filename filters and automatic extraction.

<table>
  <thead>
    <tr>
      <th width="412" align="left">Files and folders</th>
      <th width="174"><a href="https://github.com/ipsingh06/seedsync/tree/v0.8.6">v0.8.6</a></th>
      <th width="252">1.x</th>
    </tr>
  </thead>
  <tbody>
    <tr><td>Path pairs</td><td align="center">One</td><td align="center"><strong>Several</strong></td></tr>
    <tr><td>Status updates</td><td align="center">Live</td><td align="center"><strong>Faster and more accurate</strong></td></tr>
    <tr><td>Large libraries</td><td align="center">One list</td><td align="center"><strong>All files or 25–1,000 per page</strong></td></tr>
    <tr><td>Auto-queue</td><td align="center">Global</td><td align="center"><strong>Per folder</strong></td></tr>
    <tr><td>Bulk actions</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>File count and disk usage by folder</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>File counts by status</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Sort by size, speed, ETA or date</td><td align="center">—</td><td align="center">✅</td></tr>
  </tbody>
</table>

<table>
  <thead>
    <tr>
      <th width="412" align="left">Transfers and automation</th>
      <th width="174">v0.8.6</th>
      <th width="252">1.x</th>
    </tr>
  </thead>
  <tbody>
    <tr><td>LFTP transfers</td><td align="center">SFTP</td><td align="center"><strong>SFTP or FTPS</strong></td></tr>
    <tr><td>rclone over SFTP</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Set a speed limit in Settings</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Skip files and folders by pattern</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Check files for corruption</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Custom staging folder</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Retry failed file moves</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Extract each archive to its own folder</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Auto-delete remote copies (opt-in)</td><td align="center">—</td><td align="center">✅</td></tr>
  </tbody>
</table>

<table>
  <thead>
    <tr>
      <th width="412" align="left">Access, alerts and recovery</th>
      <th width="174">v0.8.6</th>
      <th width="252">1.x</th>
    </tr>
  </thead>
  <tbody>
    <tr><td>Notifications via Apprise or webhooks</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Browser sign-in on trusted devices</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>API keys with custom permissions</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Search log history by date, level or text</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Restore queued folders after a restart</td><td align="center">—</td><td align="center">✅</td></tr>
    <tr><td>Guided upgrade with backup and restore</td><td align="center">—</td><td align="center">✅</td></tr>
  </tbody>
</table>

## Installation

Run SeedSync with Docker on Linux, Raspberry Pi, Windows or macOS. You’ll need SSH access to your seedbox. Set up administrator access on a trusted network.

**[Install SeedSync](src/python/docs/install.md)** · [Upgrade from v0.8.6](src/python/docs/upgrade.md) · [Seeding with hard links](src/python/docs/usage.md#recommended-setup) · [FAQ](src/python/docs/faq.md)

[Releases](https://github.com/truedarkdev/seedsync/releases) · [Security](SECURITY.md) · [Contribute](doc/DeveloperReadme.md) · [License](LICENSE.txt)
