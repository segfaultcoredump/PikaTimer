/* 
 * Copyright (C) 2026 John Garner
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package org.pikatimer.results;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.pikatimer.results.ResultCalculator.Read;
import org.pikatimer.results.ResultCalculator.SplitPoint;
import org.pikatimer.results.ResultCalculator.Times;

public class ResultCalculatorTest {

    // Timing locations
    static final int START = 1;
    static final int FINISH = 2;
    static final int TURN = 3;
    static final int FAR = 4;

    /** "7:00:20", or with hours past 24 for later days */
    static Duration t(String s) {
        String[] p = s.split(":");
        return Duration.ofHours(Long.parseLong(p[0])).plusMinutes(Long.parseLong(p[1]))
                .plusSeconds(p.length > 2 ? Long.parseLong(p[2]) : 0);
    }

    static class Course {
        String wave = "7:00:00";
        List<Duration> waves = new ArrayList<>(List.of(t("7:00:00")));
        Duration maxStart;
        List<SplitPoint> splits = new ArrayList<>();
        List<Read> reads = new ArrayList<>();
        List<Read> backups = new ArrayList<>();
        Map<Integer,Duration> overrides = new HashMap<>();

        /** Locations in course order, the first is the start and the last the finish. Split IDs are 100 + index. */
        static Course of(int... locations) {
            Course c = new Course();
            for (int i = 0; i < locations.length; i++)
                c.splits.add(new SplitPoint(100 + i, i + 1, locations[i], Duration.ZERO));
            return c;
        }
        Course minTime(int index, String min) {
            SplitPoint s = splits.get(index);
            splits.set(index, new SplitPoint(s.id(), s.position(), s.locationID(), t(min)));
            return this;
        }
        Course maxStart(String m) { maxStart = t(m); return this; }
        Course waves(String assigned, String... all) {
            wave = assigned;
            waves = new ArrayList<>();
            for (String w : all) waves.add(t(w));
            return this;
        }
        Course read(int location, String time) { reads.add(new Read(t(time), location)); return this; }
        Course backup(int location, String time) { backups.add(new Read(t(time), location)); return this; }
        Course override(int index, String time) { overrides.put(100 + index, t(time)); return this; }
        /** Relative to the start: stored negated, as processBib does */
        Course relativeOverride(int index, String time) { overrides.put(100 + index, t(time).negated()); return this; }

        ResultCalculator.Input input() {
            reads.sort(Comparator.comparing(Read::time));
            backups.sort(Comparator.comparing(Read::time));
            return new ResultCalculator.Input("1", t(wave), waves, maxStart, splits, reads, backups, overrides);
        }
        Times calc() { return ResultCalculator.calculate(input()); }
        String early() { return ResultCalculator.earlyStart(input()).map(Object::toString).orElse("none"); }
    }

    static Duration chip(Times r) { return r.getFinishDuration().minus(r.getStartDuration()); }
    static Duration gun(Times r) { return r.getFinishDuration().minus(r.getWaveStartDuration()); }

    static void assertChipGun(String chip, String gun, Times r) {
        assertEquals(t(chip), chip(r), "chip time");
        assertEquals(t(gun), gun(r), "gun time");
        assertTrue(r.isSeen());
    }
    static void assertNoFinish(Times r) { assertEquals(Duration.ZERO, r.getFinishDuration(), "finish"); }

    // ---- The scenarios from the review ----

    @Test @DisplayName("1: separate mats")
    void separateMats() {
        assertChipGun("0:23:50", "0:24:10", Course.of(START, FINISH).read(START, "7:00:20").read(FINISH, "7:24:10").calc());
    }

    @Test @DisplayName("2: single mat")
    void singleMat() {
        assertChipGun("0:23:50", "0:24:10", Course.of(START, START).maxStart("0:10").read(START, "7:00:20").read(START, "7:24:10").calc());
    }

    @Test @DisplayName("3: single mat, only a finish read")
    void singleMatFinishOnly() {
        assertChipGun("0:24:10", "0:24:10", Course.of(START, START).maxStart("0:10").read(START, "7:24:10").calc());
    }

    @Test @DisplayName("4: single mat, slower than an hour")
    void singleMatSlow() {
        assertChipGun("1:04:40", "1:05:00", Course.of(START, START).maxStart("0:10").read(START, "7:00:20").read(START, "8:05:00").calc());
    }

    @Test @DisplayName("5: lap split at the start mat")
    void lapSplitAtStart() {
        Times r = Course.of(START, START, FINISH).read(START, "7:00:20").read(START, "7:25:00").read(FINISH, "7:50:00").calc();
        assertEquals(t("7:00:20"), r.getStartDuration());
        assertEquals(t("7:25:00"), r.getSplitTime(2));
        assertChipGun("0:49:40", "0:50:00", r);
    }

    @Test @DisplayName("6: separate mats, first start read 70 minutes late")
    void veryLateStart() {
        assertChipGun("0:30:00", "1:40:00", Course.of(START, FINISH).read(START, "8:10:00").read(FINISH, "8:40:00").calc());
    }

    @Test @DisplayName("6b: as 6, with a Max Start left over from when the mats were shared")
    void veryLateStartIgnoresUnusedMaxStart() {
        assertChipGun("0:30:00", "1:40:00", Course.of(START, FINISH).maxStart("0:10").read(START, "8:10:00").read(FINISH, "8:40:00").calc());
    }

    @Test @DisplayName("7: start and finish only on the backup")
    void backupStartAndFinish() {
        assertChipGun("0:24:30", "0:25:00", Course.of(START, FINISH).backup(START, "7:00:30").backup(FINISH, "7:25:00").calc());
    }

    @Test @DisplayName("7b: start and finish only on the backup, single mat")
    void backupStartAndFinishSingleMat() {
        assertChipGun("0:24:24", "0:25:00", Course.of(START, START)
                .backup(START, "7:00:30").backup(START, "7:00:36").backup(START, "7:25:00").calc());
    }

    @Test @DisplayName("8: backup split read after the finish isn't used")
    void backupSplitAfterFinish() {
        Times r = Course.of(START, TURN, FINISH).read(START, "7:00:20").read(FINISH, "7:24:10").backup(TURN, "7:40:00").calc();
        assertEquals(Duration.ZERO, r.getSplitTime(2));
        assertChipGun("0:23:50", "0:24:10", r);
    }

    @Test @DisplayName("9: overrides")
    void overrides() {
        Times r = Course.of(START, TURN, FINISH).read(START, "7:00:20").read(TURN, "7:10:00").read(FINISH, "7:24:10")
                .override(0, "7:01:00").override(1, "7:11:00").override(2, "7:26:00").calc();
        assertEquals(t("7:01:00"), r.getStartDuration());
        assertEquals(t("7:11:00"), r.getSplitTime(2));
        assertEquals(t("7:26:00"), r.getFinishDuration());

        r = Course.of(START, TURN, FINISH).read(START, "7:00:20").read(TURN, "7:10:00").read(FINISH, "7:24:10")
                .relativeOverride(1, "0:12:00").relativeOverride(2, "0:25:00").calc();
        assertEquals(t("7:00:20"), r.getStartDuration());
        assertEquals(t("7:12:20"), r.getSplitTime(2));
        assertEquals(t("7:25:20"), r.getFinishDuration());

        r = Course.of(START, TURN, FINISH).override(2, "7:26:00").calc();
        assertChipGun("0:26:00", "0:26:00", r);
    }

    // Java only reuses Integer objects up to 127, so these IDs are never the same object
    @Test @DisplayName("10: timing location IDs past 127")
    void largeLocationIDs() {
        assertChipGun("0:23:50", "0:24:10", Course.of(200, 201).read(200, "7:00:10").read(200, "7:00:20").read(201, "7:24:10").calc());
        // Walks past a split that was missed
        Times r = Course.of(200, 202, 201).read(200, "7:00:20").read(201, "7:24:10").calc();
        assertEquals(Duration.ZERO, r.getSplitTime(2));
        assertChipGun("0:23:50", "0:24:10", r);
    }

    @Test @DisplayName("12: only a read long before the race")
    void preRaceReadOnly() {
        assertFalse(Course.of(START, FINISH).read(FINISH, "6:30:00").calc().isSeen());
        assertFalse(Course.of(START, FINISH).read(START, "6:30:00").calc().isSeen());
        assertFalse(Course.of(START, FINISH).read(FAR, "7:30:00").calc().isSeen(), "a location the event doesn't use");
        assertFalse(Course.of(START, FINISH).calc().isSeen());
        assertTrue(Course.of(START, FINISH).read(START, "6:52:00").calc().isSeen());
        assertTrue(Course.of(START, FINISH).backup(START, "7:00:05").calc().isSeen());
    }

    // ---- Backup reads (R1.5) ----

    @Test
    void backupFillsTheLastIntermediateSplit() {
        Times r = Course.of(START, TURN, FAR, FINISH).read(START, "7:00:20").read(TURN, "7:10:00").read(FINISH, "7:40:00")
                .backup(FAR, "7:25:00").calc();
        assertEquals(t("7:10:00"), r.getSplitTime(2));
        assertEquals(t("7:25:00"), r.getSplitTime(3));
    }

    @Test
    void backupSplitUsesItsOwnMinimumTime() {
        // The turn is at least 20 minutes in, so the first backup read there is a stray
        Times r = Course.of(START, TURN, FINISH).minTime(1, "0:20").minTime(2, "0:10")
                .read(START, "7:00:20").read(FINISH, "7:50:00")
                .backup(TURN, "7:12:00").backup(TURN, "7:25:00").calc();
        assertEquals(t("7:25:00"), r.getSplitTime(2));
    }

    @Test
    void backupReadsAreAllLookedAt() {
        Times r = Course.of(START, TURN, FAR, FINISH).read(START, "7:00:20")
                .backup(TURN, "7:10:00").backup(FAR, "7:20:00").backup(FINISH, "7:30:00").calc();
        assertEquals(t("7:10:00"), r.getSplitTime(2));
        assertEquals(t("7:20:00"), r.getSplitTime(3));
        assertEquals(t("7:30:00"), r.getFinishDuration());
    }

    @Test
    void backupFinishComesAfterTheLastSplit() {
        Times r = Course.of(START, TURN, FAR, FINISH).read(START, "7:00:20").read(TURN, "7:10:00").read(FAR, "7:20:00")
                .backup(FINISH, "7:15:00").backup(FINISH, "7:30:00").calc();
        assertEquals(t("7:30:00"), r.getFinishDuration());
    }

    @Test
    void backupStartMustLeaveTimeForTheFirstSplit() {
        Times r = Course.of(START, TURN, FINISH).minTime(1, "0:10").read(TURN, "7:15:00").read(FINISH, "7:30:00")
                .backup(START, "7:00:30").backup(START, "7:12:00").calc();
        assertEquals(t("7:00:30"), r.getStartDuration());
    }

    @Test
    void backupDoesNotReplaceAPrimaryTime() {
        Times r = Course.of(START, FINISH).read(START, "7:00:20").read(FINISH, "7:24:10")
                .backup(START, "7:00:40").backup(FINISH, "7:24:30").calc();
        assertChipGun("0:23:50", "0:24:10", r);
    }

    @Test
    void startOverrideBeatsABackupRead() {
        Times r = Course.of(START, FINISH).override(0, "7:00:20").read(FINISH, "7:24:10").backup(START, "7:05:00").calc();
        assertEquals(t("7:00:20"), r.getStartDuration());
        assertEquals(t("0:23:50"), chip(r));
    }

    // ---- Shared start location ----

    @Test
    void startOverrideOnASingleMat() {
        // The read right after the override is the start crossing, not a 5 second finish
        Times r = Course.of(START, START).override(0, "7:00:20").read(START, "7:00:25").read(START, "7:24:10").calc();
        assertEquals(t("7:24:10"), r.getFinishDuration());
        assertEquals(t("0:23:50"), chip(r));
    }

    @Test
    void lastReadInTheWindowIsTheStart() {
        assertChipGun("0:22:00", "0:24:10", Course.of(START, START).read(START, "7:00:10").read(START, "7:01:00").read(START, "7:02:10").read(START, "7:24:10").calc());
    }

    @Test
    void minimumTimeEndsTheStartWindow() {
        // Six minute laps inside of a ten minute window
        Times r = Course.of(START, START, START).minTime(1, "0:05").minTime(2, "0:05")
                .read(START, "7:00:20").read(START, "7:06:20").read(START, "7:12:20").calc();
        assertEquals(t("7:00:20"), r.getStartDuration());
        assertEquals(t("7:06:20"), r.getSplitTime(2));
        assertEquals(t("7:12:20"), r.getFinishDuration());
    }

    @Test
    void lapsWithTheStartReadMissing() {
        Times r = Course.of(START, START, FINISH).read(START, "7:25:00").read(FINISH, "7:50:00").calc();
        assertEquals(t("7:25:00"), r.getSplitTime(2));
        assertChipGun("0:50:00", "0:50:00", r);
    }

    @Test
    void preGunReadsOnASingleMat() {
        Times r = Course.of(START, START).read(START, "6:58:00").read(START, "7:00:20").read(START, "7:24:10").calc();
        assertChipGun("0:23:50", "0:24:10", r);
    }

    @Test
    void backupStartWithAPrimaryFinishInALaterWavesWindow() {
        // The backup shows that they went with their own wave, so 7:43 is a finish
        Times r = Course.of(START, START).waves("7:00", "7:00", "7:40").read(START, "7:43:00").backup(START, "7:00:30").calc();
        assertChipGun("0:42:30", "0:43:00", r);
    }

    // ---- Several waves ----

    private Course secondWave(int... locations) {
        return Course.of(locations).waves("7:40", "7:00", "7:40");
    }

    @Test @DisplayName("Started with the first wave, finished before their own")
    void earlyStarterFinishedFirst() {
        Course c = secondWave(START, FINISH).read(START, "7:00:30").read(FINISH, "7:28:00");
        Times r = c.calc();
        assertTrue(r.isSeen());
        assertEquals(t("7:00:30"), r.getSplitTime(0), "last seen at the start");
        assertEquals(t("7:40:00"), r.getStartDuration());
        assertNoFinish(r);
        assertEquals("PT-39M-30S", c.early());
    }

    @Test @DisplayName("Started with the first wave, finished after their own started")
    void earlyStarterFinishedLater() {
        Course c = secondWave(START, FINISH).read(START, "7:00:30").read(FINISH, "7:55:00");
        assertChipGun("0:15:00", "0:15:00", c.calc());
        assertEquals("PT-39M-30S", c.early());
    }

    @Test @DisplayName("Early starter with no start mat")
    void earlyStarterFinishMatOnly() {
        Course c = secondWave(START, FINISH).read(FINISH, "7:28:00");
        assertTrue(c.calc().isSeen());
        assertNoFinish(c.calc());
        assertEquals("PT-12M", c.early());
    }

    @Test @DisplayName("Early starter on a single mat")
    void earlyStarterSingleMat() {
        Course c = secondWave(START, START).read(START, "7:00:30").read(START, "7:28:00");
        assertTrue(c.calc().isSeen());
        assertNoFinish(c.calc());
        assertEquals("PT-39M-30S", c.early(), "from the first crossing, not the finish");

        c = secondWave(START, START).read(START, "7:00:30").read(START, "7:45:00");
        assertEquals("PT-39M-30S", c.early(), "the second read could be a finish");
    }

    @Test
    void readBeforeTheCutoffIsNotAStart() {
        Course c = secondWave(START, FINISH).read(START, "6:30:00");
        assertFalse(c.calc().isSeen());
        assertEquals("none", c.early());
    }

    @Test
    void waitingInTheCorralIsNotEarly() {
        Course c = secondWave(START, FINISH).read(START, "7:39:00").read(START, "7:40:20").read(FINISH, "8:05:00");
        assertChipGun("0:24:40", "0:25:00", c.calc());
        assertEquals("none", c.early());

        c = secondWave(START, START).read(START, "7:39:00").read(START, "7:40:20").read(START, "8:05:00");
        assertChipGun("0:24:40", "0:25:00", c.calc());
        assertEquals("none", c.early());
    }

    @Test
    void warmUpAcrossASingleMatIsNotEarly() {
        Course c = Course.of(START, START).read(START, "6:52:00").read(START, "7:00:20").read(START, "7:24:10");
        assertChipGun("0:23:50", "0:24:10", c.calc());
        assertEquals("none", c.early());
    }

    @Test
    void startOverrideClearsTheEarlyFlag() {
        assertEquals("none", secondWave(START, FINISH).read(START, "7:00:30").override(0, "7:40:00").early());
    }

    @Test @DisplayName("Started with a later wave: allowed, gun time from their own")
    void lateStarter() {
        for (int finish : new int[]{FINISH, START}) {
            Course c = Course.of(START, finish).waves("7:00", "7:00", "7:40").read(START, "7:40:20").read(finish, "8:10:00");
            assertChipGun("0:29:40", "1:10:00", c.calc());
            assertEquals("none", c.early());
        }
    }

    @Test
    void lateStarterStillOnASingleMatCourse() {
        assertNoFinish(Course.of(START, START).waves("7:00", "7:00", "7:40").read(START, "7:40:20").calc());
    }

    @Test
    void lateStarterWaitingAtASingleMat() {
        Course c = Course.of(START, START).waves("7:00", "7:00", "7:40")
                .read(START, "7:37:00").read(START, "7:39:30").read(START, "7:40:20").read(START, "8:10:00");
        assertChipGun("0:29:40", "1:10:00", c.calc());
    }

    @Test
    void lateStarterWaitingForAMuchLaterWave() {
        Course c = Course.of(START, FINISH).waves("7:00", "7:00", "8:20")
                .read(START, "8:05:00").read(START, "8:18:00").read(START, "8:20:15").read(FINISH, "8:50:15");
        assertChipGun("0:30:00", "1:50:15", c.calc());
        assertEquals("none", c.early());
    }

    @Test
    void passingTheStartMatLaterOnIsNotAStart() {
        assertChipGun("1:59:40", "2:00:00", Course.of(START, FINISH).read(START, "7:00:20").read(START, "8:15:00").read(FINISH, "9:00:00").calc());
    }

    @Test
    void finishBetweenWavesIsAFinish() {
        assertChipGun("0:24:10", "0:24:10", Course.of(START, START).waves("7:00", "7:00", "7:40").read(START, "7:24:10").calc());
    }

    @Test
    void finishDuringALaterWavesStart() {
        // Their own start was read, so the read at 7:43 can only be the finish
        assertChipGun("0:42:40", "0:43:00", Course.of(START, START).waves("7:00", "7:00", "7:40").read(START, "7:00:20").read(START, "7:43:00").calc());
        // Same if they were seen on course
        Times r = Course.of(START, TURN, START).waves("7:00", "7:00", "7:40").read(TURN, "7:20:00").read(START, "7:43:00").calc();
        assertChipGun("0:43:00", "0:43:00", r);
    }

    // ---- Long events ----

    @Test @DisplayName("Finish on the second day")
    void pastTwentyFourHours() {
        Times r = Course.of(START, FAR, FINISH).read(START, "7:00:20").read(FAR, "25:30:00").read(FINISH, "38:10:20").calc();
        assertEquals(t("25:30:00"), r.getSplitTime(2));
        assertChipGun("31:10:00", "31:10:20", r);
    }

    @Test
    void strayReadsAfterTheFinish() {
        assertChipGun("0:23:50", "0:24:10", Course.of(START, FINISH).read(START, "7:00:20").read(FINISH, "7:24:10").read(FINISH, "7:30:00").calc());
        assertChipGun("0:23:50", "0:24:10", Course.of(START, START).read(START, "7:00:20").read(START, "7:24:10").read(START, "7:40:00").calc());
    }

    @Test
    void strayReadBeforeTheStart() {
        Course c = Course.of(START, TURN, FINISH).read(TURN, "7:00:04").read(START, "7:02:00").read(TURN, "7:15:00").read(FINISH, "7:30:00");
        Times r = c.calc();
        assertEquals(t("7:02:00"), r.getStartDuration());
        assertEquals(t("7:15:00"), r.getSplitTime(2));
        assertChipGun("0:28:00", "0:30:00", r);

        r = Course.of(START, TURN, FINISH).read(TURN, "7:00:04").backup(START, "7:02:00").read(TURN, "7:15:00").read(FINISH, "7:30:00").calc();
        assertEquals(t("7:15:00"), r.getSplitTime(2));
        assertChipGun("0:28:00", "0:30:00", r);
    }

    @Test
    void quickFirstSplitWithTheStartReadMissing() {
        // They walk by the start mat on the way to the car
        Times r = Course.of(START, TURN, FINISH).read(TURN, "7:03:10").read(FINISH, "7:16:00").read(START, "7:30:00").calc();
        assertEquals(t("7:03:10"), r.getSplitTime(2));
        assertChipGun("0:16:00", "0:16:00", r);
    }
}
