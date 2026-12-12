---
title: "Desktop GUI"
---

Vykar includes a desktop GUI for managing repositories, running backups, and browsing/restoring snapshots. It is built with [Slint](https://slint.dev/).

[![Vykar GUI](/images/gui-screenshot.webp)](/images/gui-screenshot.webp)

- Run backups on demand
- List snapshots, browse their contents, and restore files
- Run in the system tray with periodic background backups
- Uses the same `vykar.yaml` as the CLI. Forms cover the common settings; the **Advanced** page edits the file as text. The GUI reads the file again after each save and when you press **Reload** in Advanced; changes made by other programs are picked up then, not automatically.
- Recovery: **Clear Sessions** (the repository's **Settings** page) removes leftover vykar 0.24 lock files and every session marker of that repository after a confirmation, like `vykar clear-sessions`; use it only when nothing is using the repository

Background backups follow the [`schedule`](/configuration#schedule) section of the config. The GUI and `vykar daemon` share one scheduler lock, so only one of them schedules at a time. Each repository's next run is counted from the end of its last cycle, as in the daemon. A manual *Back up all* moves only the slots it overran, like `SIGUSR1`.

## The window

The sidebar has these entries:

- **Overview**: every repository with its snapshot count and last snapshot, every source, and buttons to add either, plus summaries of the schedule and retention rules. **Full Backup Cycle** runs the same cycle as *Back up all* in the tray; the **Backup** button on a repository or source row runs only a backup of that repository or source, without prune or compact. On a first run with no configuration file, the GUI creates one and opens a setup wizard that adds folders and a repository.
- **Repositories**: one entry per repository. The selected one shows **Summary**, **Snapshots**, **Find Files** and **Settings**. **+ Add repository** adds a local, S3, REST or SFTP repository and initializes it or adopts an existing one.
- **Sources**: one entry per source, then **+ Add source**.
- **Config**: **Schedule**, **Retention**, and **Advanced**, the text editor for everything the forms do not cover.
- **Log** and **Settings**.

## Sources

Each entry under **Sources** is one source as vykar resolves it, under the label its snapshots carry. Until a repository is configured nothing resolves, so the list shows the sources as written in the file.

**+ Add source** (also on the Overview) asks for one or more folders and a name. The name starts as the first folder's name, must differ from every existing source, and cannot be changed in the form afterwards (only in Advanced), because snapshots are grouped by it. Each add writes one labelled entry:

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
| Exclusions | `exclude` | The global `exclude_patterns` also apply. |
| Exclude if present | `exclude_if_present` | Either the global list, or an own list that replaces it. An empty own list skips nothing. |
| Options | `one_file_system`, `git_ignore`, `xattrs` | Each shows whether it is set for this source or comes from the global setting. |
| Repositories | `repos` | See below. |

The label, hooks, command dumps and per-source retention are shown but edited in **Advanced**. The **Backup** button on the source's Overview row backs it up to every repository that includes it.

**Repositories.** With **All repositories, including ones added later** checked, the entry has no `repos` list, so the source is backed up to every repository, also ones added later. Unchecked, the source goes only to the repositories ticked below it, written as a `repos` list; a repository added later does not back it up until you tick it. At least one repository stays ticked. A repository without a `label` cannot be chosen on its own, and a `repos` name that matches no repository is shown as not in the configuration.

**Plain entries.** Sources written as plain paths (`- /home/user/Documents`) form one source, named after the folder, or `default` for several (see [Sources](/configuration#sources)). The first save on its page rewrites all plain entries as one labelled entry with that name, so existing snapshots and retention rules keep matching. Likewise, changing the folders of an entry without `label` writes its current label into the entry. Several plain entries cannot be removed in one step: save any change first, which converts them, or remove them in Advanced.

**Remove source** removes the entry from the configuration file after a confirmation. No snapshots are deleted. Retention rules set on the source itself go with it, so pruning then applies the global rules to its snapshots.

## Editing the configuration

- Forms save only on **Save**. A save is refused while the Advanced editor has unsaved changes, or when the file changed on disk since the GUI loaded it (press **Reload** in Advanced).
- A save rewrites only the entry or section the form edits; the rest of the file stays byte for byte. Comments inside the rewritten part can be lost.
- Lists written in flow style, such as `exclude: ["*.tmp"]`, can be edited. A list you change is written back in block style; lists you did not change are left as written.
- Parts the GUI cannot edit safely are shown read-only with a link to Advanced, for example a flow-style `sources: [...]` list, YAML anchors or aliases, or a `${VAR}` placeholder in a checkbox setting.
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
