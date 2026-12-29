# Release notes

Releases create a GitHub Release after successful Central publication and the
signed tag push. The helper verifies the four Java distribution binaries
and four signatures, stages them in a draft, verifies all uploaded bytes, and then
publishes. Existing releases and drafts fail without replacing notes or assets.
Staging dry runs never create GitHub releases.
See [signing and recovery](../scripts/release/SIGNING.md) before retrying any step.

`.github/release.yml` excludes PRs labeled `omit-from-release-notes`. The label is
for GitHub release presentation. Local Jira label-event callers ignore its manual
addition/removal while preserving other Jira events. Existing Jira copies are not
cleaned; other synchronization paths can restore previously copied metadata.

## Automatic labeling

The workflow uses pinned `actions/labeler` with `.github/labeler.yml` and verification
helpers from the trusted base revision. The checkout includes `.github/` tooling
and repository-root files. Dependency installation uses the pinned lockfile with
lifecycle scripts disabled.
It runs on PR open, synchronize, reopen, edit and close events, with manual
dispatch for backfill. No PR code is checked out or executed. Manual dispatch
must select the repository default branch.

Every changed filename must match the configured support paths. Explicit README
and changelog paths, reactor `src/test/` trees, the listed ordinary CI workflows,
release helper tests, `.gitignore` and `renovate.json` qualify. Production code and
resources, POMs, `Makefile`, executable examples, release helpers, release workflows
and composite actions, release-note configuration, lockfiles and unknown paths
remain visible. Author, title, `chore` and `dependencies` labels do not determine
exclusion. When files stop matching, the stock labeler is skipped and the
"Remove unverified omission label" step attempts to remove the label.

Before running the stock action, the verifier requires a complete, unique file
listing with stable head and base revisions. Both names of a renamed file must
match the same filename policy. It rechecks the snapshot after classification.
Failed or skipped verification or classification triggers an attempt to remove
the omission label. Cleanup can fail during API outages, and a PR can change after
the final check; these checks do not guarantee atomicity or race freedom. Inspect
the current files and labels before generating notes.

## Before generating notes

Complete these steps before merging the release pull request:

1. Identify every PR since the previous release, including older merged PRs.
2. Backfill labels through Actions → Classify release notes → Run workflow, or:

   ```sh
   gh workflow run label-release-notes.yml --ref master -f pull-request=123
   ```

3. Wait for classification to succeed. Review each PR's changed files and current
   omission label, including both names of renamed files. Correct labels manually
   when needed; another classification run reapplies the filename policy.
4. Generate notes after this inspection. Label changes do not update notes that
   have already been published.
