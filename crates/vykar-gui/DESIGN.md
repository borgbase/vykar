# Vykar desktop design principles

People open Vykar to check their backups, recover files or change what happens
next. Make those tasks easy to recognize, even for someone who last opened the
app months ago.

## Give each page one job

Start with the question the page answers. Use that question to decide what
deserves space and which action, if any, deserves emphasis.

| View | Question |
| --- | --- |
| Overview | What is backed up where, and what needs attention? |
| Repository summary | What does this repository contain, and how recent are its snapshots? |
| Snapshots and Find files | Which snapshot or file do I want to recover? |
| Source and Repository settings | What am I backing up, and where does it go? |
| Exclusions & file handling | Which files and folders should sources back up? |
| Passphrase & compression | How do repositories get their passphrases and compress new data? |
| Schedule and Pruning | When do backups run, and which snapshots do I keep? |
| Configuration editor | How do I inspect or edit the full configuration? |
| Log | What happened during an operation? |
| App settings | How does the desktop app behave? |

Use **progressive disclosure**. Show a source's name and destinations on
Overview. Show its exclusions and file handling settings on the source page. Keep specialist
settings available through the configuration editor. Add a form control when
it supports a common task, makes an important capability discoverable or
prevents a likely mistake.

## Make scope and consequences clear

- Name the selected repository or source in the page heading. Keep global
  actions in the page header and actions for individual items beside them.
- Show the effective value and where it comes from. For example, “Every 6 hours
  · Global” or “Every 12 hours · Custom”. Explain which
  repositories or sources override a global rule.
- Keep inherited values visible while editing a custom setting. On a repository's
  or source's settings page, group overrides under **Backup options**.
  Show **Customize** for global values and **Edit** for custom ones. The
  **File handling** row uses **Edit** because each option inherits independently.
  Opening the pickers leaves the source unchanged. Preserve edits when
  switching rows and mark changed rows **Unsaved**. On a collapsed
  row, **Global →** opens the global page without starting an edit. In the
  expanded row, use the page name. Omit the global value when the pickers
  already show it or repository rules apply.
  **Reset to global** collapses the row and restores inheritance for that
  setting on Save. Use **Reset to repository rules** when repository retention
  rules apply. Source exclusions add to the global patterns, so their row
  never shows a global value.
  Link each exception to its source or repository and summarize its effect.
  For credentials, describe only the method.
- Use **Back up** for a single repository or source. Explain that a source
  goes to every repository that includes it. **Back up all & prune** runs the full
  cycle, which can also prune snapshots and compact repositories. Make that
  difference visible before the user acts.
- Give at most one action per view primary emphasis. Keep destructive actions
  separate from routine work. Describe what will be removed, what will remain
  and whether the operation can be undone. Offer a preview when practical.

For example, removing a source leaves existing snapshots in place. If that
source had its own retention rules, also explain which rules will apply to
those snapshots in future.

## Report only what Vykar knows

Distinguish configuration, activity and results. A schedule describes intent.
A snapshot records a point in time. Neither establishes that the last scheduled
cycle succeeded or that the stored data passed verification.

- Say **Last snapshot** when the timestamp belongs to a snapshot. Use relative
  times for scanning and make precise times available for investigation.
- Give different measurements different names. **Stored data** counts stored
  chunks once across the repository and can include unreferenced chunks
  until compaction. **Original size** describes one snapshot. On Summary,
  label the sum of original sizes as **Across snapshots**.
- Distinguish loading, empty, unavailable and unknown. A repository that
  cannot be reached has an unknown snapshot count. Showing zero would tell
  the user it is empty.
- Put problems beside the affected item. Explain what happened and give a
  useful next step when the cause is known. Keep technical detail in the log.

## Use familiar, consistent language

Keep the domain terms **source**, **repository** and **snapshot** consistent
across the app, CLI and documentation. Explain technical terms through their
effects. For example, introduce **Pruning** with “Choose which
snapshots to keep.” Explain pruning where deletion matters.

Use sentence case for headings and controls. Use verbs for actions and nouns
for destinations. Write “Back up” for the action and “backup” for the noun.
Use the same label in the sidebar, page heading and links to that page.
For the compact **Global →** link, include the page name in its accessible label.
Keep configuration keys available where useful for editing YAML.

## Make editing predictable

Use a consistent header for configuration forms. Show **Discard** and **Save**
only while there are changes.
Make unsaved changes visible, put validation near the relevant field and
preserve input after a failed save. Explain read-only values and point to the
configuration editor when it can help. Keep immediate app preferences distinct
from forms that require saving.

Before leaving an edited form, offer Cancel, Discard and Save. Continue after
Save only when the change succeeds. Keep unrelated YAML formatting intact and
confirm successful saves beside the form actions.

## Build a readable visual hierarchy

- Use a small set of text styles for page titles, section headings, body text
  and supporting details. Give warnings at least the legibility of body text.
- Align equivalent rows and columns. Use more space between groups than
  within them. Let short sections follow their content. Add borders only
  where spacing and alignment leave grouping unclear.
- Respect system text sizing, themes and platform keyboard conventions.
  Aim for at least 4.5:1 contrast for normal text in both light and dark themes.
- Pair color with text or another visible cue. Provide visible keyboard focus
  and accessible names for actions. Make essential information available
  without hovering. Let errors wrap before sacrificing their meaning.

## Review checklist

- [ ] Can someone identify the page, the affected items and the main action?
- [ ] Does the summary make sense without knowing the configuration syntax?
- [ ] Are defaults, overrides, observed results and unknowns distinguishable?
- [ ] Can someone predict what will change or be deleted before acting?
- [ ] Are loading, empty, busy, error and read-only states understandable?
- [ ] Does the layout work with long names, many entries and a small window?
- [ ] Can someone complete the task by keyboard, with enlarged text and in
      either theme?

## Design references

These principles adapt [Nielsen's usability heuristics](https://www.nngroup.com/articles/ten-usability-heuristics/)
and the GNOME Human Interface Guidelines on [design principles](https://developer.gnome.org/hig/principles.html),
[writing](https://developer.gnome.org/hig/guidelines/writing-style.html) and
[buttons](https://developer.gnome.org/hig/patterns/controls/buttons.html).
Use [WCAG 2.2](https://www.w3.org/TR/WCAG22/) as a reference for measurable
accessibility targets.
