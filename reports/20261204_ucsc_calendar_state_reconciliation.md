# UCSC calendar reliability closeout - 2026-12-04

Status: complete

## What was wrong

The 2026-12-04 publication incident had two related causes:

1. A publisher run received an unsafe empty response for `year3-exams`, so the fail-closed policy correctly retained the last good public publication instead of replacing it.
2. Six legacy future records had a `TENTATIVE` status while their descriptions also contained the generated `cancelled after two consecutive valid upstream snapshots omitted this future event` note. The source was now valid and still omitted those records, so the effective state was cancellation but the stored text was contradictory.

The affected records were the 15 December Year 1 Basic Sciences exam, the 16/17/21 December Year 2 exam records, and the 15/22 January Year 3 First Aid records. They remain visible with their original UIDs and `STATUS:CANCELLED`; they are not silently deleted.

## Repair

- Added state normalization on load, status-payload import, and omission transitions.
- Made status and generated reliability notes one state machine: tentative records contain only the tentative note; confirmed cancellations contain only the confirmed note.
- Preserved the existing fail-closed rule, stable UIDs, visible cancelled events, atomic publication, freshness leases, coalesced incidents, Telegram behavior, and native Calendar grace handling.
- Added a regression test for the legacy contradictory-note case.
- Published the repair to `main` as commit `4b97e766`.

## Verification

- Remote reliability suite: 35/35 passed before publication refresh.
- Local reliability suite: 41/41 passed after the same patch was applied to the Mac runtime bundle.
- Calendar contract validator: `CONTRACT_OK`; 8 feeds.
- Local pipeline verify: `ok: true`, 8 feeds, no errors.
- Hosted publisher recovery: run `47356761151`, success.
- Public sentinel: run `47356987490`, success.
- Final sentinel on closeout commit `0b25b2bc`: run `47358801884`, success; recovery and unresolved-alert steps were not needed.
- Public probe at 2026-12-04T14:49:18Z: `ok: true`; all 8 feeds healthy, no failures, no stale feeds. Counts were Year 1 exams 103, Year 2 exams 98, Year 3 exams 8, Year 2 lessons 264, Year 3 lessons 137, Italy holidays 89, Tartu Year 1 lessons 58, and Year 1 lessons 0.
- Public freshness lease: expires 2026-12-04T15:27:25Z.
- Contradiction audit: zero records contain both the provisional-tentative and confirmed-cancelled notes.
- GitHub issue audit: no open issues; issues 1-14 are closed, including publication issue #4 and Telegram issue #2.
- Mac backstop at 2026-12-04T15:45:42+01:00: hosted/local publication, Apple Calendar watchdog, calendar projection, reminder projection, and preliminary reconciliation all passed; LaunchAgent last exit code is 0.
- Native observer: AppleScript; native watchdog `ok: true` with no failures.

## Incident interpretation

The older failed publisher run `47352496800` is historical evidence for this repair, not an unresolved incident. The repeated missing-path lines in `launchd.stderr.log` are also historical: the active plist now points to the LM41 backstop script and its latest run exited 0. The old log is retained for auditability.

No required work remains. The hosted monitor and the Mac backstop continue to provide independent freshness and native-surface checks.
