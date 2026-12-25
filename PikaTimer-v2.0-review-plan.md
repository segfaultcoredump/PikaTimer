# PikaTimer v2.0: Code Review Findings and Fix Plan

**Scope:** branch `v2.0` at commit `3197184` ("Add manual option to select timer"), about 47k lines of Java plus the FXML views. All line numbers below refer to that commit.

**Method:** this was a static read of the code. Nothing was built or run, and the repository has no tests. Reproduce each item, ideally with a failing test, before fixing it. The 1.5 user manual couldn't be fetched (the download host blocks automated access), so findings are measured against the code, the README, `TODO.txt`, and what the UI promises.

**Severity**
- **P1**: wrong results or awards, or lost data, during a live event.
- **P2**: a crash, stale data, or silent misbehavior that has a workaround.
- **P3**: a confusing UI, dead code, or polish.

---

## Instructions for Claude Code

1. Start with **Phase 0**. It builds the test harness that the Phase 1 fixes depend on.
2. Use one branch or PR per item ID (e.g. `R1.1`), and put the ID in the commit message. Branch off `v2.0`.
3. Follow `CLAUDE.md`. Schema changes go in a new Flyway migration (`V2_0_3__*.sql` or later); never edit `B2__baseline.sql` or the existing `V2_0_x` files. Register any new entity in `HibernateUtil.getConfiguration()`.
4. If a background thread touches a JavaFX property or an `ObservableList`, wrap the change in `Platform.runLater`.
5. After changing results processing, existing events need a full recalculation (R0.2). Mention this in release notes.
6. The **Open questions** at the end need a decision from the maintainer. Don't guess on those; ask.

---

## Phase 0: Safety net

### R0.1 Add a unit-test harness and extract the scoring engine (prerequisite)
- `ResultsDAO.processBib()` (lines 500–955) mixes DAO lookups with the matching algorithm, so it can't be tested.
- Add JUnit 5 and `maven-surefire-plugin` to `pom.xml`, in test scope only. Confirm the shade/jDeploy packaging is unchanged.
- Move the per-wave body of `waves.forEach(...)` (lines 554–953) into a pure class, e.g. `org.pikatimer.results.ResultCalculator`.
  - **Input:** wave start; ordered splits (timing-location ID, position, min time); race and wave max start; primary cooked times; backup cooked times; override map.
  - **Output:** start, wave start, split map, finish.
  - `processBib` keeps the DAO plumbing and calls the calculator.
- Write the scenario tests listed in **Test scenarios** at the end. Several should fail against the current code.
- **Done when:** `mvn -B package` runs the tests, they capture today's behavior, and each R1.x fix turns its failing test green.

### R0.2 Add a "Recalculate all results" action
- The user has no way to rebuild every result:
  - `ResultsDAO.reprocessAllResults()` (line 488) only re-queues bibs that are already in the in-memory results map. That means bibs with a stored result plus any processed this session.
  - `getResults()` (lines 132–380) loads stored rows on open and never recomputes them, so stale results survive restarts and upgrades.
- Add a Results-tab button that queues every participant's bib plus every bib found in cooked times.
- Consider running it automatically when Flyway applied migrations on open. `FXMLopenEventController` (lines 141–157) already detects pending migrations.
- **Done when:** after the R1 fixes, one click corrects an existing event, and the header shows "Recalculating…" while it runs.

---

## Phase 1: Results correctness

### R1.1 [P1] A shared start/finish timing location never produces a finish time, and "Max Start" is not wired up
- **Where:**
  - `ResultsDAO` line 571 and the start branch at lines 725–753.
  - `Race.raceMaxStart` (`Race.java` 251–273).
  - UI in `FXMLRaceDetailsController` 312–355 and 846–854.
- **What happens:**
  - The Race Details tab shows **Max Start** (default 10 min) when Start Location equals Finish Location. `TODO.txt` marks "Chip start time cutoff to support single timing location for start/finish" as DONE. But `raceMaxStartDuration()` is never read except by the UI and Copy Race.
  - In `processBib`, a read at split[0]'s location while `splitIndex == 0` goes to the start branch. That branch never advances `splitIndex`, so every later read at the same location also lands there and overwrites the chip start.
  - With one mat for start and finish and no intermediate splits, **no runner ever gets a finish**. They show as "Still On Course", with a chip start equal to their finish crossing.
  - A runner with no start read (gun start) also loses their finish, because their finish read becomes their start.
- **Fix:**
  - Compute `maxStart`: the race max start if > 0, otherwise the wave max start if > 0, otherwise 1 h.
  - Accept a start-location read as a start only when `timestamp <= waveStart + maxStart`. This applies to the first read too, not just to the loop continuation.
  - Once the window closes, advance `splitIndex` to 1.
  - Apply the same window to the backup-start block (lines 842–860).
- **Done when:**
  - Single-mat 5K (wave 07:00:00, start read 07:00:20, finish read 07:24:10, max start 10:00) gives chip 23:50 and gun 24:10.
  - A runner with only a finish read gets the gun time.

### R1.2 [P1] The start loop takes every start-location read for a hard-coded hour, which breaks loop courses
- **Where:** `ResultsDAO` line 571 (`maxWaveStart = waveStart.plus(Duration.ofHours(1)); //FIX THIS!`) and the do/while at lines 732–738.
- **What happens:**
  - Every read at the start location until gun + 1 h counts as a start crossing, and the last one wins.
  - On a course that comes back over the start mat within an hour (for example a 2-loop 10K whose lap split uses the start location), the lap crossing replaces the chip start and the lap split is lost.
  - The next split's "Minimum time from previous split" is applied only after this loop, so it doesn't help.
- **Fix:**
  - Use the R1.1 window.
  - Also end the start loop at `start + next split's min time` when that is set.
  - Remove the `FIX THIS` constant.
  - `Wave.waveMaxStart` (`Wave.java` 184–203) has no UI. Either expose it in the wave dialog or delete it.
- **Done when:** a loop course with a lap crossing of the start mat at 25:00 keeps the original chip start and records the lap split.

### R1.3 [P1] Editing a wave's start time in a multi-wave race doesn't recalculate results
- **Where:** `FXMLRaceDetailsController.editWave()` lines 996–1007.
- **What happens:** other ways of changing the start do recalculate: the single-wave Start Time field (line 826) and the Start Trigger Lookup dialog (`FXMLTimingController`, around 1410). The wave dialog only saves the wave. Gun times and chip-start windows for that wave stay wrong until each bib is processed again for some other reason.
- **Fix:** if the start changed, call `ResultsDAO.getInstance().reprocessWaveResults(w)` after `raceDAO.updateWave(w)`.
- **Done when:** moving wave 2 from 07:05 to 07:10 updates its runners' gun times right away.

### R1.4 [P1] Changing start/finish locations or other split settings leaves results stale until an easy-to-miss button is clicked
This is the example from the request, and it's also listed in `TODO.txt` ("Recalc race results if start/finish timing splits changed").
- **Where:** in `FXMLRaceDetailsController`:
  - Location combos: 312–339.
  - `splitUpdateResultsButton`: hidden at 435–440 and **never made visible**.
  - `updateResultsButton`: 463–468, shown by the splits list listener at 751–757.
- **What happens:**
  - These changes all affect `processBib`, but none of them triggers a recalculation:
    - Start/finish location.
    - Adding, removing, or reordering splits.
    - A split's location or min time.
  - A "Recalculate Results" button appears next to Finish Location only if the race already has results, and only through a list-update event.
  - Until someone clicks it, generated (and auto-uploaded) reports use stale results.
  - The second "Recalculate Results" button, in the splits section, can never appear.
- **Fix:**
  - When a processing-relevant setting changes, call `ResultsDAO.reprocessRaceResults(race)` directly. The results thread already batches the work. The relevant settings are:
    - Start/finish location.
    - Split add, remove, or reorder.
    - Split location or min time.
    - Race max start.
    - Wave start.
  - Don't recalculate for settings that only matter when reports are built: name, distance, cutoff, mandatory, and ignore (`processResult()` applies those).
  - Delete `splitUpdateResultsButton`. Either delete `updateResultsButton` too, or turn it into an always-visible "Recalculate" action.
- **Done when:** changing Finish Location updates the Results tab with no further clicks.

### R1.5 [P1] Bugs in backup-time processing
All of these are in `ResultsDAO.processBib`. Fix them during the R0.1 extraction, and rewrite the backup pass with an explicit cursor instead of `c = list.get(index++)`.

| Line(s) | Bug |
|---|---|
| 895 | `if (nextSeen.isZero()) r.getFinishDuration();` does nothing. It should be `nextSeen = r.getFinishDuration();`. As written, a backup split read that comes after the finish can be accepted. |
| 878, 904 | The min-time window is looked up with `splitIndex`, which is left over from the primary loop, instead of the split being filled (`si`). |
| 892 | `n < splits.size()-1` skips the last intermediate split. Split-map keys are positions 2..N-1, so the bound should be `n < splits.size()`. |
| 848 | `r.getSplitTime(1)` is always zero, because the start is stored under key 0 and intermediates start at key 2. The rule that limits the start by the first split's min time never runs. Use key 2 / `splitArray[1]`. |
| 924–927 | Returns "out of backup times" before the backup-finish block, even though that block resets the index anyway. Because the index advances before `c` is examined, the last backup read is often never looked at. Example: backup reads [start 07:00:30, finish 07:25] and no primary start → the start loop uses up both indices, and the backup finish is never applied. |
| 934–936 | `r.getSplitTime(si) != Duration.ZERO` compares references, not values, and the loop bounds (`si = 1 .. finishSplit-1`) skip the last intermediate split (position N-1). |

### R1.6 [P2] Timing-location IDs are compared by object identity
- **Where:** `ResultsDAO` line 738 (`==`), 780 (`!=`), and 792 (`==`). All compare boxed `Integer`s.
- **What happens:** this only works while IDs are 127 or lower, because Java caches small `Integer` objects. IDs come from an `increment` generator, so a long-lived template event where locations have been added and removed can pass 127 and silently stop matching starts and splits.
- **Fix:** use `Objects.equals`.

### R1.7 [P1] "Award Eligible" and "Award Gender Override" on the participant form have no effect
- **Where:** saved by `Participant` (lines 675–690) and `FXMLParticipantController` (701–702, 980–981). Never read by:
  - `RaceAwards.getAwardWinners()` (about lines 135–160).
  - `reports/Award.java` (about lines 118–130).
  - `AwardCategory.process()`.
  - `SexGroups.listSexGroups()`.
- **What happens:** a timer who unticks Award Eligible for a pacer, elite, or staff runner will still see that runner win an award.
- **Fix:**
  - Exclude `getAwardEligible() == false` in both award paths.
  - When `awardSexOverride` isn't blank, use it for award grouping (and only for awards).
  - See the open question about whether ineligible runners keep their places.

### R1.8 [P2] Split cutoffs mark runners OCO, but no report or screen shows it
- **Where:** `processResult()` lines 1133–1152 sets `pr.oco`, `ocoSplit`, `ocoTime`, and `ocoCutoffTime`, then returns before the finish is set.
- **What happens:** those fields are read only in `ResultsDAO` and `ProcessedResult`. Runners over a split cutoff show up as DNF or "Started" with no reason given.
- **Fix:** show "OCO" with the split name in the Overall text, HTML5, CSV, and JSON reports, the same way race-cutoff OCO is shown, and add an OCO flag on the Results tab.

### R1.9 [P2] "Ignore time to this split" charges the runner when a read is missing
- **Where:** `processResult()` lines 1111–1124.
- **What happens:**
  - The neutral time is subtracted only when the previous split time exists. If the runner missed the previous mat, they are charged for the neutral section.
  - If the ignored split's own read is missing, nothing is subtracted.
- **Fix:** when either read around the neutral section is missing, flag the result for review and show the flag on the Results tab. Don't silently charge the runner. Measuring from the start would over-credit them instead, so that's a policy choice for the maintainer.

### R1.10 [P3] Multiple penalties or bonuses for one runner
- **Where:** `processResult()` lines 1166–1188.
- **What happens:** each override adds up correctly in the finish time. However, `penaltyTime`, `bonusTime`, and the note keep only the last one, and the second override overwrites `rawChipFinishTime` with a value that's already adjusted.
- **Fix:** sum the overrides, keep every note, and record the raw finish once.

### R1.11 [P2] Any stray read makes a runner "Started" / "Still On Course"
- **Where:** `processBib` line 575 and `Result.setWaveStartDuration`.
- **What happens:** every result gets the wave start, which also becomes the start when there's no chip start. So a bib whose only reads are before the race still gets a non-empty result. Examples: a chip test at packet pickup, or a warm-up lap across the finish before the gun. That runner is counted as Started / Still On Course and listed as "**Started**" in in-progress reports.
- **Fix:** keep a result only if it has a chip start inside the start window, any split, a finish, or an override.

### R1.12 [P2] Changing the event date doesn't recompute ages from birthdays
- **Where:** `Participant.setBirthday(String)` (lines 503–531) and `FXMLEventController.setEventDate()` (290–294).
- **What happens:** age is computed from the birthday against the event date at load or import time. Changing the event date only saves the event. Ages, and therefore age groups and awards, stay based on the old date until restart, then change silently.
- **Fix:** when the event date changes, recompute and save the age of everyone with a birthday, and queue their bibs for recalculation.

### R1.13 [Enhancement] Places are always ranked by chip time
- **Where:** `ProcessedResult.compareTo()` (lines 264–337) and the tie handling in `processReports` (1279–1346).
- **What happens:** places use chip time only, while each award category has its own "Use Chip Time" toggle. Many road races rank by gun time, so the runner placed #1 overall can differ from the gun-time Overall award winner.
- **Fix:** add a race-level **Rank by: Chip / Gun** setting and use it for sorting, ties, and the places shown in reports.

---

## Phase 2: Data integrity, crashes, and threading

### D2.1 [P1] Database transactions are never rolled back
- **Where:** there are 66 `beginTransaction()` calls and only 5 rollbacks. Sessions are bound to their thread (`current_session_context_class=thread`).
- **What happens:**
  - If an exception happens between `beginTransaction()` and `commit()` (constraint violation, lock timeout, full disk), the thread's session keeps an open transaction. Every later `beginTransaction()` on that thread should then fail with "Transaction already active".
  - On the results thread (`ResultsDAO` 239–264) or the cooked-time writer (`TimingDAO` 333–350), that would mean nothing else is saved for the rest of the session, while the UI still looks normal.
- **Fix:**
  - Add `HibernateUtil.inTransaction(Consumer<Session>)` and `fromTransaction(Function<Session,T>)` helpers that commit, or roll back and rethrow.
  - Move the DAOs onto them.
  - In the background loops: roll back, log, and keep going.
- **Done when:** a forced exception in one results batch is followed by a successful save in the next.

### D2.2 [P1] Renaming a timing location to blank deletes it, even when splits use it
- **Where:** the edit-commit handlers in `FXMLEventController` (169–184) and `FXMLTimingController` (235–250).
- **What happens:** a blank name calls `removeTimingLocation(tl)` directly. That skips the "in use by the following splits" check that the Remove button performs. It also wipes every raw and cooked time for the location (`TimingDAO.removeTimingLocation` 716–733), and leaves splits pointing at a deleted location. Commit `1d2f26f` patched the resulting NPE, not the cause.
- **Fix:** send blank-name commits through the guarded remove, with a confirmation that the location's times will be deleted. Or just put the old name back.

### D2.3 [P2] The remove-race check tests the wrong race
- **Where:** `FXMLEventController.removeRace()`.
- **What happens:**
  - Line 587: `x.getAutoAssignRaceID() >= 0` blocks removing **any** race whenever **any** location auto-assigns to some race. It should compare to `r.getID()`.
  - If a race has both assigned runners and an auto-assign location, the second alert text replaces the first.
  - Line 622: `select(raceList.indexOf(0))` searches the race list for the number 0 and gets -1. Nothing ends up selected and the details pane is disabled.
- **Fix:** compare to `r.getID()`, show both messages when both apply, and use `select(0)`.

### D2.4 [P1] Copy Race bugs
All in `FXMLEventController.copyRace()`, lines 404–560:
- **Line 501:** `raceDAO.updateSegment(s)` saves the **source** segment instead of `newSegment`. The copied segments exist only in memory and are gone when the event is reopened. `hidden`, `useCustomPace`, and `customPace` aren't copied either.
- **Split options aren't copied:** min time, cutoff, relative/absolute, mandatory, and ignore.
- **Line 538:** the race name is used as a regex (`"(?i)" + name`) and as the replacement string. Names like `5K (Kids)`, or names containing `$` or `+`, throw or replace the wrong text. Use `Pattern.quote` and `Matcher.quoteReplacement`.
- **Line 541:** `substring(0, i)` throws when the output filename has no extension (`i == -1`), which aborts the copy halfway through.
- **Bib ranges:** waves copy the source's bib ranges, so the two races now overlap. Bib-based assignment (`ParticipantDAO.getWaveByBib` and the participant form) then enters every new runner into both races. Clear the ranges on copy, or ask for new ones.

### D2.5 [P2] Overrides are left behind when a split is deleted, a bib changes, or a participant is deleted
- **Where:** overrides are keyed by bib and split ID. `RaceDAO.removeSplit`, `RaceDAO.removeRace`, and the bib change/delete paths in `ParticipantDAO` leave them in place. The override list cell (`FXMLTimingController`, around 656 and 665) calls `getParticipantByBib(...).fullNameProperty()` and `getSplitByID(...).splitNameProperty()` without null checks.
- **What happens:**
  - The cell throws an NPE and the override list stops rendering.
  - A penalty quietly moves to whoever is given that bib later.
- **Fix:**
  - Make the cell null-safe (show "Unknown bib" / "Deleted split").
  - Delete or flag overrides when their split is deleted.
  - Offer to move overrides when a bib changes.

### D2.6 [P2] "Re-Assign" and auto-assign remove runners from their other races
- **Where:** `FXMLResultsController` 724–756 and `TimingLocation.prepareCookedTime()` 235–247. Both call `p.setWaves(w)`.
- **What happens:**
  - `setWaves` replaces **all** of the participant's waves, so a runner entered in two races (a supported feature) is dropped from the other one.
  - Neither path calls `RunSignUpDAO.allowsWaveChange()`, which the Participants tab does (`FXMLParticipantController` 793 and 942).
  - Auto-assign also changes participant JavaFX properties and calls `updateParticipant` from the reader thread.
- **Fix:**
  - Replace only the wave in the affected race (see the open question).
  - Apply the RSU check on both paths.
  - Move auto-assign updates onto the FX thread.

### D2.7 [P2] The course-record thread dies on its first unexpected exception
- **Where:** `ResultsDAO` 324–363, which catches only `InterruptedException`.
- **What happens:**
  - `getRaceByID(...)` returns null for a deleted race, which causes an NPE. The thread ends silently (`Task` swallows the exception) and course records stop updating.
  - After that, once 100k results have been queued, `checkForCRQueue.add()` (line 303) throws on every batch.
- **Fix:** catch `Exception` inside the loop, null-check the race, and use `offer()` instead of `add()`.

### D2.8 [P2] Report runs can overlap
- **Where:** `processReports()` (1203–1366) starts a new thread on every call: the auto-update timer, "Process All", and each report's "Process Now".
- **What happens:** report-type objects keep per-run state in their fields (e.g. `reports/Overall.java` 56–70), and they're shared between runs. Two runs for the same race can interleave and write the same files. A large race with slow FTP and 30-second auto-processing makes this likely.
- **Fix:** give each race a single-threaded executor, and merge requests that arrive while a run is already going.

### D2.9 [P3] Duplicate result rows are possible
- **Where:** `results` has no unique key on `(bib, race_id)`. See `getResults()`, lines 148–172.
- **What happens:** if duplicate rows exist, `getResults()` adds both to the race list but tracks only one in `resultsMap`. The runner appears twice in reports, taking two places, and the extra row can never be removed.
- **Fix:** dedupe on load. Optionally add a migration that dedupes and then adds a unique index.

### D2.10 [P3] Credentials are stored in plain text in the `.pika` file
- **Where:** FTP/SFTP `password` and the RSU password and OAuth tokens are ordinary columns in the event database.
- **What happens:** sharing an event file shares the credentials.
- **Fix:** move them to per-user preferences or the OS keychain (`TODO.txt` already plans account profiles), or strip them in an "Export event" action.

### D2.11 [P3] Smaller robustness items
- **Unstable `equals`/`hashCode`:** they're built on mutable fields — Wave (name/start/position), Split (distance/cutoff/location), and TimingLocation (name). `hashCode` also hashes the property object while `equals` compares the value. Use the ID or UUID, as `Race` and `Participant` already do.
- **DB writes during loading:** `Race.setRaceDistanceUnits()` (184–198) writes every split to the database from inside a JPA setter that Hibernate also calls while loading.
- **Unit changes don't convert distances:** switching units leaves the numbers as they are (5 km becomes "5 mi"). Ask whether to convert.
- **Binding recreated on every call:** in `Wave.waveDisplayNameProperty()`, line 266 declares a local `waveDNBinding` that shadows the field, so every call builds a new binding.
- **Listener leaks in `FXMLResultsController`:** a `listWaves()` listener is added for every table row (740) and never removed, and the `useCustomHeaderCheckBox` listener (290) is added again on every race switch.
- **Logging:** replace the 8 `printStackTrace()` calls with the logger.
- **Dead code:** `ResultsDAO.clearResultsByParticipant()` is empty, `FXMLopenEventController.cloneEvent()` is empty and wired to nothing, and `Race.relayRace` is never used.

---

## Phase 3: Half-built or duplicated features (finish or hide)

| Feature | Current state | Recommendation |
|---|---|---|
| Lap Race toggle, Min Lap Time, Lap Exit Location (Race Details) | Saved to the DB; nothing in results processing reads them | Hide until lap logic exists (`TODO.txt` lists lap support as open) |
| Max Start | UI only | Wire it up (R1.1) |
| Wave max start | In the model, no UI | Expose it or remove it (R1.2) |
| Award Eligible / Award Gender Override | UI and DB only | Wire them up (R1.7) |
| Second "Recalculate Results" button (splits section) | Never visible | Remove it (R1.4) |
| "Announcer" toggle on the location **and** on each input | Both fire, so a bib can be announced twice. The input-level toggle fires before the location's time filters and also announces reads the filters later drop (`TimingLocationInput` 465, `TimingLocation` 204) | Keep the location-level toggle only |
| Timing locations edited on both the Race Details and Timing tabs | Rename works differently on each tab (list-cell edit vs. bound text field) | Keep one editor; make the other list read-only |

---

## Phase 4: UI clarity

- **"Race" and "Event" are half-swapped.**
  - The `.pika` file is the "Event" on the open screen, but the Race Details tab labels its name field **"Race Name"**.
  - Individual races are called "Events" on the Race Details tab ("Events", "Event Name", "Event Details", "Event Options", "Copy Event") but "Race" elsewhere: "Auto-Assign to Race" on the Timing tab, "Unable to Remove Race", "This race currently has assigned runners", and "Confirm Race Removal… remove the X event".
  - Three messages in the Start Time Trigger lookup (`FXMLTimingController` 1206, 1264, 1381) send users to an "Event Details tab" that doesn't exist. Line 1206 also prints a literal `\n`, because the string contains `\\n`.
  - Pick one convention (RunSignUp-style: Event = the file, Race = each distance) and sweep the FXML and the Java strings.
- **Wave dialog** (`editWave`, line 970): both bib fields are labeled "Start Bib". Changing a wave's bib range doesn't reassign existing participants and doesn't say so. Offer "Reassign N participants now?".
- **Split cutoff toggle** (`editSplit` 1209–1226 and 1301):
  - When "Relative to Start" is off, the value is a time of day, but the field still uses the duration pattern `H:MM[:ss]` and gives no hint.
  - The DB column is named `CUTOFF_ABSOLUTE` but stores "is relative" (`Split.java` 266).
  - Label the modes explicitly ("Elapsed from start" / "Time of day") and switch the input pattern with the mode. Rename the Java accessor and keep the column name.
- **Max Start:** add a tooltip explaining what it does.
- **The Results tab shows raw times, not scored results.**
  - The "Finish" column is chip time.
  - Penalties and bonuses, OCO, missed mandatory splits, and ignored-split pauses aren't reflected, and there are no place columns. The tab can disagree with every report.
  - Rename "Finish" to "Chip", and add columns from `processResult()`: adjusted chip and gun times, OA/Sex/AG places, and flags.
- **Auto-assign race combo** (`FXMLTimingController` 584–597): the choice is saved only when the combo loses focus, so picking a race and then switching tabs may not stick. Save on selection.
- **Auto-process reports** (`FXMLResultsController` 847–853): resets to Off / 5 minutes on every launch, so after a restart mid-race, uploads stop with no warning. Save the setting per event and make "Auto-process is OFF" obvious.
- **Event date safety:**
  - Readers drop reads that are before the event date.
  - Reads from later days become offsets of 24 h or more.
  - New files default the event date to the day they were created.
  - Warn when reads arrive more than about 24 h away from the event date.
- **Typos:**
  - "Disqulify"
  - "Bib Assignemtn Error"
  - "Please enter a optional note (optional)"
  - "To manuall adjust"
  - "Fiter" (award category)
  - "Maping" (twice, chip→bib dialog)
  - "GLP v3" (open screen)
- **Stale link:** the open screen still links to `pikatimer.com`; commit `015764a` moved the project to `pikatimer.org`.
- **Tab order (optional):** Awards sits between Race Details and Participants. Consider moving it next to Results, where awards are actually used.

---

## Phase 5: Tech debt (optional, before the planned Hibernate 7 upgrade)
- The code has 53 calls to `Session.save`, `saveOrUpdate`, `update`, and `delete`. Hibernate 6 deprecated these, and Hibernate 7 **removed** them. Switch to `persist`, `merge`, and `remove` as part of the D2.1 helper work.

---

## Test scenarios for R0.1

Use wave 07:00:00 and the default min times unless noted.

| # | Setup | Expected |
|---|---|---|
| 1 | Separate start/finish mats; start 07:00:20, finish 07:24:10 | chip 23:50, gun 24:10 (baseline) |
| 2 | **Single mat**; start 07:00:20, finish 07:24:10, max start 10:00 | chip 23:50 *(fails today)* |
| 3 | Single mat; only a finish read at 07:24:10 | gun = chip = 24:10 *(fails today)* |
| 4 | Single mat; runner slower than 1 h (start 07:00:20, finish 08:05:00) | chip 1:04:40 *(fails today)* |
| 5 | Loop course: lap split at the start location, read at 07:25:00; finish 07:50:00 on another mat | chip start 07:00:20 kept, lap split recorded *(fails today)* |
| 6 | Separate mats; first start read 70 min after the gun | start = the late read (keep today's behavior) |
| 7 | Primary has no start or finish; backup has start 07:00:30 and finish 07:25 | finish from backup *(fails today)* |
| 8 | Backup intermediate read after the primary finish | not used *(fails today, line 895)* |
| 9 | Absolute and relative overrides at start, intermediate split, and finish | match the override |
| 10 | Timing-location IDs 200 and 201 | same as scenario 1 *(fails today)* |
| 11 | Ignored split, previous split missed | result flagged for review *(today the neutral time is silently charged)* |
| 12 | Only a pre-race read (06:30 at the finish mat) | empty result, not "Started" *(fails today)* |
| 13 | Participant status DNS | no result |

Add manual UI checks for R1.3, R1.4, D2.2, D2.4, and D2.6.

---

## Open questions for the maintainer
1. **Max Start:** should it be measured from each wave's start? Should it also apply when the start and finish mats are separate, replacing the 1 h default?
2. **Automatic recalculation:** recalculate automatically after setting changes (recommended), or keep a prompt?
3. **Award Eligible = false:** exclude only from awards, keeping overall and AG places (recommended)? Or remove from placings too?
4. **Ranking default:** chip or gun when the new Rank-by setting is added?
5. **"Re-Assign" for a multi-race runner:** move them within or into one race, or replace everything?
6. **Naming:** confirm Event = file and Race = distance before the terminology sweep.
