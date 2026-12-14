---
title: "Desktop GUI"
---

Vykar includes a desktop GUI for managing repositories, running backups, and browsing/restoring snapshots. It is built with [Slint](https://slint.dev/).

[![Vykar GUI](/images/gui-screenshot.webp)](/images/gui-screenshot.webp)

- Run backups on demand
- List snapshots, browse their contents, and restore files
- Run in the system tray with periodic background backups
- Uses the same `vykar.yaml` as the CLI. Forms cover the common settings; the **Configuration editor** edits the file as text. The GUI reads the file again after each save and when you press **Reload** in the **Configuration editor**; changes made by other programs are picked up then, not automatically.
- Recovery: **Clear sessions** on the **Repository settings** page removes leftover vykar 0.24 lock files and every session marker of that repository after a confirmation, like `vykar clear-sessions`; use it only when nothing is using the repository

Background backups follow the [`schedule`](/configuration#schedule) section of the config. The GUI and `vykar daemon` share one scheduler lock, so only one of them schedules at a time. Each repository's next run is counted from the end of its last cycle, as in the daemon. A manual *Back up all & prune* moves only the slots it overran, like `SIGUSR1`.

## The window

On first run without a configuration file, Vykar creates one and opens a setup wizard to add folders and a repository.

- **Overview** shows repositories, sources, schedules and snapshot retention. **Back up all & prune** runs the full cycle, including pruning and compaction when applicable, just like **Back up all & prune** in the tray. **Back up** on an individual row skips pruning and compaction.
- **Repositories** lists each repository with its own **Summary**, **Snapshots**, **Find files** and **Repository settings** pages. Choose **+ Add repository** to create or connect a local, S3, REST or SFTP repository.
- **Sources** lists each source and offers **+ Add source**.
- **Global settings** holds **Defaults**, **Schedule** and **Snapshot retention**: the values every repository and source uses unless it has its own. See [Defaults and overrides](#defaults-and-overrides).
- **Configuration editor** lets you edit the complete YAML configuration.
- **Log** shows activity. **App settings** controls startup and background preferences. **Start at login** always starts Vykar in the background. Turn it off to choose the background preference independently.

**Summary** shows the selected repository's schedule and retention rules, marked **Default** when they come from the global settings. **Overview** shows “Varies by repository” when schedules differ. The **Schedule** page indicates when another window or the daemon handles scheduling.

In **Summary**, **Stored data** counts stored chunks once across the repository, including unreferenced chunks until compaction. **Original size** and **Compressed size** on the cards are summed across the repository's snapshots, so data shared between snapshots is counted once per snapshot. In the snapshot tables, **Original size** is the size of that one snapshot before compression and deduplication.

## Defaults and overrides

The pages under **Global settings** edit the top-level sections of the configuration file:

| Page | Keys | Notes |
|------|------|-------|
| Defaults, **Source defaults** | `exclude_patterns`, `exclude_if_present`, `one_file_system`, `git_ignore`, `xattrs` | Apply to every source. |
| Defaults, **Repository defaults** | `compression`, `encryption` | The passphrase setting changes how Vykar obtains the passphrase, not the passphrase of any repository. Existing data keeps its current compression. |
| Schedule | `schedule` | Scheduled backups only run while Vykar is running. |
| Snapshot retention | `retention` | Which snapshots pruning keeps. |

A repository or source uses these values until it gets its own. Each setting that can be overridden has a **Use default …** checkbox on the **Repository settings** or source page, with the current default shown below it and a button that opens the page where the default is set. Unchecking it shows the fields for an own value, which is written into that repository's or source's entry; checking it again returns to the default.

| Page | Can override |
|------|--------------|
| Repository settings | Passphrase, compression, schedule, snapshot retention |
| Source | Skip list, backup options, snapshot retention |

A repository's own section replaces the global one as a whole, as described for [per-repository schedules](/configuration#per-repository-schedules).

**Repository settings** also holds connection settings such as S3 keys or the REST access token, **Clear sessions** and **Remove from configuration**, which removes the entry from the configuration file without deleting backup data. The URL and label of a repository are changed in the **Configuration editor**.

Pruning runs during scheduled backups, with **Back up all & prune**, and when you choose **Prune** on a repository's **Snapshots** page. Backing up one source or repository does not prune.

## Sources

Each entry under **Sources** is one source as vykar resolves it, under the label its snapshots carry. Until a repository is configured nothing resolves, so the list shows the sources as written in the file.

**+ Add source** in the sidebar asks for one or more folders and a name. The name starts as the first folder's name, must differ from every existing source, and cannot be changed in the form afterwards (only in the **Configuration editor**), because snapshots are grouped by it. Each add writes one labelled entry:

```yaml
sources:
  - label: documents
    path: /home/user/Documents
```

Several folders in one add become one source with `paths:`.

Selecting a source opens its page. The form edits these keys of the source's entry:

| Group | Key | Notes |
|-------|-----|-------|
| Folders | `path` / `paths` | At least one folder stays. |
| Repositories | `repos` | See below. |
| Exclude patterns | `exclude` | The global `exclude_patterns` also apply. |
| Skip folders containing | `exclude_if_present` | **Use default skip list**, or an own list that replaces it. An empty own list skips nothing. |
| Backup options | `one_file_system`, `git_ignore`, `xattrs` | **Use default backup options**, or set each one to on, off or its default. |
| Snapshot retention | `retention` | **Use default retention rules**, or own rules for this source's snapshots. |

The label, hooks and command dumps are shown but edited in the **Configuration editor**. The **Back up** button on the source's Overview row backs it up to every repository that includes it.

**Repositories.** With **All repositories** selected, the entry has no `repos` list, so the source is backed up to every repository, also ones added later. With **Selected repositories**, the source goes only to the repositories ticked below it, written as a `repos` list; a repository added later does not back it up until you tick it. At least one repository stays ticked. A repository without a `label` cannot be chosen on its own, and a `repos` name that matches no repository is shown as not in the configuration.

**Plain entries.** Sources written as plain paths (`- /home/user/Documents`) form one source, named after the folder, or `default` for several (see [Sources](/configuration#sources)). The first save on its page rewrites all plain entries as one labelled entry with that name, so existing snapshots and retention rules keep matching. Likewise, changing the folders of an entry without `label` writes its current label into the entry. Several plain entries cannot be removed in one step: save any change first, which converts them, or remove them in the **Configuration editor**.

**Remove source** removes the entry from the configuration file after a confirmation. No snapshots are deleted. Retention rules set on the source itself go with it, so pruning then applies the global rules to its snapshots.

## Editing the configuration

- Forms save only on **Save**. A save is refused while the **Configuration editor** has unsaved changes, or when the file changed on disk since the GUI loaded it (press **Reload** in the **Configuration editor**).
- A save rewrites only the entry or section the form edits; the rest of the file stays byte for byte. Comments inside the rewritten part can be lost.
- Lists written in flow style, such as `exclude: ["*.tmp"]`, can be edited. A list you change is written back in block style; lists you did not change are left as written.
- Parts the GUI cannot edit safely are shown read-only with a link to the **Configuration editor**, for example a flow-style `sources: [...]` list, YAML anchors or aliases, or a `${VAR}` placeholder in a checkbox setting.
- Passphrases entered in the GUI are stored in the configuration file.

## Installing

### macOS

A signed app bundle (`Vykar Backup.app`) is included in the release archive. Download the latest release from the [releases page](https://github.com/borgbase/vykar/releases), extract it, and drag the app to your Applications folder.

### Linux

Download the AppImage from the [releases page](https://github.com/borgbase/vykar/releases). It bundles most dependencies and runs on x86_64 Linux distributions with glibc 2.39+ (Ubuntu 24.04+, Fedora 40+, Arch, etc.):

```bash
chmod +x vykar-gui-*-x86_64.AppImage
./vykar-gui-*-x86_64.AppImage
```

AppImages require FUSE 2 to run. If you get a FUSE-related error, either install it or use the extract-and-run fallback:

```bash
# Install FUSE 2 (Ubuntu 24.04+)
sudo apt install libfuse2t64

# Or run without FUSE
APPIMAGE_EXTRACT_AND_RUN=1 ./vykar-gui-*-x86_64.AppImage
```

Alternatively, the Intel glibc release archive includes a bare `vykar-gui` binary. It needs fontconfig, FreeType and xkbcommon at runtime, which desktop distributions already ship.

The tray icon uses the StatusNotifierItem protocol, so the desktop needs a tray host for it. KDE Plasma, Xfce and most other desktops include one; GNOME needs the [AppIndicator extension](https://extensions.gnome.org/extension/615/appindicator-support/).

To build from source, install the development headers:

```bash
sudo apt install libfontconfig1-dev libfreetype-dev libxkbcommon-dev
cargo build --release -p vykar-gui
```

The binary is at `target/release/vykar-gui`.

### Windows

The GUI is included in the Windows release archive. Download the latest release from the [releases page](https://github.com/borgbase/vykar/releases) and extract `vykar-gui.exe`.
