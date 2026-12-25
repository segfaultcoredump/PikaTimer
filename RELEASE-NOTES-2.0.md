# PikaTimer 2.0: changes to scoring and awards

## Before you open an existing file

Some of the rules for start, split and finish times were fixed, so a few results can change. The first time you open a file that already has results, PikaTimer asks what to do:

- **Recalculate Now** applies the new rules to everybody.
- **Later** leaves the stored results alone and asks again next time. Until then, only runners with new times or changes are calculated with the new rules.

Reports, places and awards always use the rules below, whichever you choose. **Recalculate All** on the Results tab does the same at any time.

## Names

A **Race** is the file. An **Event** is one of its distances.

## Results

- **Shared start and finish mat:** a start has to be within Max Start of the wave's start (10 minutes if it isn't set). A runner who starts with a later wave gets that start instead of a false finish. If their start was missed and they finish while a later wave is starting, they stay on course until you enter a start time.
- **Separate start and finish mats:** Max Start no longer applies, even if one was saved earlier. Late starters are fine.
- **Started:** a runner counts as started from 10 minutes before the event's earliest wave, no matter which wave they are assigned to.
- **Early starters are flagged** on the Results tab when they go off before their assigned wave. Late starters are not. Gun time always runs from the assigned wave; Re-Assign corrects it.
- **Backup times** now fill any gap between two known times. A start time you entered is no longer replaced by a backup read.
- **Penalties and bonuses** add up. Saving a second one used to delete the first.
- **Ignored splits:** if a time next to one is missing, the result is flagged for review.
- **Rank by** chip time (default) or gun time, for each event.
- The text and basic HTML reports show who was over a split cutoff, and where.
- Changing locations, splits, waves or Max Start recalculates the event right away. There is no button for it any more.
- Changing the race date updates the ages of everybody with a birthday.

## Awards

- **Award Eligible** works. Runners who aren't eligible get no awards and don't use up a place, but keep their overall, sex and age group places.
  - Older versions ignored this setting, and turned it off by mistake for the first runner added by hand after opening a file. When you open an older file, PikaTimer lists the runners who have it off. Please check them.
- **Award Gender Override** works, for awards only.
- **Ties:** with ties on, everybody tied for the last award gets one. With ties off, places are always 1, 2, 3; equal times used to share a place.
- Filters and subdivisions that are switched off are ignored. Filters on custom attributes work.
- An award for a split or segment that no longer exists has no winners.

## On the screen

- **Results tab:** places, official chip and gun time, and flags (started early, over a cutoff, missed split, penalty or bonus, needs review). They follow about a second behind the times.
- **Re-Assign** only changes the event you are looking at. A runner's other events stay as they are.
- **Auto-assign** moves a runner who is in one event, and adds the event for a runner who is in several.
- Both follow the RunSignUp rules and tell you (or the log) who could not be moved.
- **Auto-process** is remembered with the file. PikaTimer asks whether to resume, and shows clearly when it is off.
- **Overrides:** deleting a runner, split or event also deletes its overrides, after asking. When a bib changes, you choose whether they move along.
- A blank name no longer deletes a timing location.
- A read is announced once, and only if it passes the location's filters.
- **Copy** also copies the split options, segments, awards and reports. Bib ranges are left blank.
