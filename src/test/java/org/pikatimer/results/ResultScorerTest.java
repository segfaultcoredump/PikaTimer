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

import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;
import org.pikatimer.participant.Participant;
import org.pikatimer.participant.Status;
import org.pikatimer.race.AgeGroups;
import org.pikatimer.race.Race;
import static org.pikatimer.results.ResultCalculatorTest.t;
import org.pikatimer.timing.Segment;
import org.pikatimer.timing.Split;
import org.pikatimer.timing.TimeOverride;
import org.pikatimer.timing.TimeOverrideType;

public class ResultScorerTest {

    static Race race(int splits) {
        Race r = new Race();
        r.setID(1);
        r.setAgeGroups(new AgeGroups());
        List<Split> list = new ArrayList<>();
        for (int i = 0; i < splits; i++) {
            Split s = new Split();
            s.setID(100 + i);
            s.setPosition(i + 1);
            s.setSplitName("Split " + (i + 1));
            list.add(s);
        }
        r.setSplits(list);
        r.setStringAttribute("TimeDisplayFormat", "[HH:]MM:SS");
        r.setStringAttribute("TimeRoundingMode", "Down");
        return r;
    }

    static Participant runner(String bib, String sex, int age) {
        Participant p = new Participant("Runner", bib);
        p.setBib(bib);
        p.setSex(sex);
        p.setAge(age);
        return p;
    }

    /** Wave start, chip start, split positions 2 and up (null for a missing one), finish */
    static Result result(String bib, String gun, String start, String finish, String... splits) {
        Result r = new Result();
        r.setBib(bib);
        r.setRaceID(1);
        r.setStartDuration(t(start));
        r.setWaveStartDuration(t(gun));
        if (finish != null) r.setFinishDuration(t(finish));
        for (int i = 0; i < splits.length; i++) if (splits[i] != null) r.setSplitTime(i + 2, t(splits[i]));
        return r;
    }

    static TimeOverride adjust(TimeOverrideType type, String time, String note) {
        TimeOverride o = new TimeOverride();
        o.setBib("1");
        o.setOverrideType(type);
        o.setTimestamp(t(time));
        o.setSplitId(-1);
        o.setNote(note);
        return o;
    }

    static ProcessedResult score(Race race, Result r, TimeOverride... overrides) {
        return ResultScorer.score(r, race, runner(r.getBib(), "F", 33), List.of(overrides));
    }

    @Test
    void basics() {
        ProcessedResult pr = score(race(2), result("1", "7:00:00", "7:00:20", "7:24:10"));
        assertEquals(t("0:23:50"), pr.getChipFinish());
        assertEquals(t("0:24:10"), pr.getGunFinish());
        assertEquals(t("7:24:10"), pr.getFinishTOD());
        assertEquals("30-34", pr.getAGCode());
        assertEquals(pr.getChipFinish(), pr.getRawChipFinishTime());
        assertEquals(pr.getGunFinish(), pr.getRawGunFinishTime());
        assertFalse(pr.getNeedsReview());
    }

    @Test
    void finishOnTheSecondDay() {
        ProcessedResult pr = score(race(2), result("1", "7:00:00", "7:00:20", "38:10:20"));
        assertEquals(t("31:10:00"), pr.getChipFinish());
        assertEquals(t("14:10:20"), pr.getFinishTOD());
    }

    @Test
    void severalPenaltiesAndBonuses() {
        ProcessedResult pr = score(race(2), result("1", "7:00:00", "7:00:20", "7:24:10"),
                adjust(TimeOverrideType.PENALTY, "0:02:00", "Cut a corner"),
                adjust(TimeOverrideType.PENALTY, "0:01:00", "Littering"),
                adjust(TimeOverrideType.BONUS, "0:00:30", ""),
                adjust(TimeOverrideType.BONUS, "0:00:10", "Helped a runner"));
        assertEquals(t("0:26:10"), pr.getChipFinish());
        assertEquals(t("0:26:30"), pr.getGunFinish());
        assertEquals(t("0:03:00"), pr.getPenaltyTime());
        assertEquals(t("0:00:40"), pr.getBonusTime());
        assertEquals(t("0:02:20"), pr.getAdjustment());
        assertEquals("Cut a corner; Littering; Helped a runner", pr.getBonusPenaltyNote());
        assertEquals(t("0:23:50"), pr.getRawChipFinishTime());
        assertEquals(t("0:24:10"), pr.getRawGunFinishTime());
    }

    @Test
    void ignoredSplit() {
        Race race = race(4);
        race.getSplits().get(2).setIgnoreTime(true);

        // 5 minutes at the train crossing
        ProcessedResult pr = score(race, result("1", "7:00:00", "7:00:00", "7:50:00", "7:20:00", "7:25:00"));
        assertEquals(t("0:45:00"), pr.getChipFinish());
        assertFalse(pr.getNeedsReview());

        // Scenario 11: either side of it is missing. The time stays, but somebody should take a look.
        pr = score(race, result("1", "7:00:00", "7:00:00", "7:50:00", null, "7:25:00"));
        assertEquals(t("0:50:00"), pr.getChipFinish());
        assertTrue(pr.getNeedsReview());
        pr = score(race, result("1", "7:00:00", "7:00:00", "7:50:00", "7:20:00", null));
        assertEquals(t("0:50:00"), pr.getChipFinish());
        assertTrue(pr.getNeedsReview());

        // They just are not there yet
        assertFalse(score(race, result("1", "7:00:00", "7:00:00", null, "7:20:00", null)).getNeedsReview());
        assertFalse(score(race, result("1", "7:00:00", "7:00:00", null)).getNeedsReview());
    }

    @Test
    void missedMandatorySplit() {
        Race race = race(3);
        race.getSplits().get(1).setMandatorySplit(true);
        ProcessedResult pr = score(race, result("1", "7:00:00", "7:00:00", "7:50:00"));
        assertNull(pr.getChipFinish());
        assertEquals(101, pr.getMissedSplit());
        
        assertNull(score(race, result("1", "7:00:00", "7:00:00", null)).getMissedSplit(), "not there yet");
        assertNull(score(race, result("1", "7:00:00", "7:00:00", "7:50:00", "7:20:00")).getMissedSplit());
    }

    @Test
    void splitCutoffs() {
        Race race = race(3);
        Split s = race.getSplits().get(1);
        s.setSplitCutoff(t("1:00:00").toNanos());
        ProcessedResult pr = score(race, result("1", "7:00:00", "7:10:00", "9:00:00", "8:10:01"));
        assertTrue(pr.getSplitOCO());
        assertEquals(101, pr.getOCOSplit());
        assertNull(pr.getChipFinish());
        assertFalse(score(race, result("1", "7:00:00", "7:10:00", "9:00:00", "8:10:00")).getSplitOCO());

        // Clock time on the second day: 14:00 
        s.setSplitCutoffIsRelative(false);
        s.setSplitCutoff(t("38:00:00").toNanos());
        assertFalse(score(race, result("1", "7:00:00", "7:10:00", null, "37:59:00")).getSplitOCO());
        assertTrue(score(race, result("1", "7:00:00", "7:10:00", null, "38:01:00")).getSplitOCO());
    }

    private static ProcessedResult runner(Race race, String bib, String sex, int age, String start, String finish) {
        return ResultScorer.score(result(bib, "7:00:00", start, finish), race, runner(bib, sex, age), List.of());
    }
    private static String places(List<ProcessedResult> l) {
        StringBuilder s = new StringBuilder();
        l.forEach(pr -> s.append(pr.getParticipant().getBib()).append(':').append(pr.getOverall()).append('/')
                .append(pr.getSexPlace()).append('/').append(pr.getAGPlace()).append(' '));
        return s.toString().trim();
    }

    @Test
    void rankByChipOrGun() {
        Race race = race(2);
        List<ProcessedResult> l = new ArrayList<>(List.of(
                runner(race, "A", "M", 30, "7:00:00", "7:20:00"),     // chip 20:00 gun 20:00
                runner(race, "B", "M", 50, "7:02:00", "7:21:00"),     // chip 19:00 gun 21:00
                runner(race, "C", "F", 30, "7:05:00", "7:26:00")));   // chip 21:00 gun 26:00
        ResultScorer.rank(l, race);
        assertEquals("B:1/1/1 A:2/2/1 C:3/1/1", places(l));

        race.setStringAttribute("rankBy", "GUN");
        l = new ArrayList<>(List.of(
                runner(race, "B", "M", 50, "7:02:00", "7:21:00"),
                runner(race, "A", "M", 30, "7:00:00", "7:20:00"),
                runner(race, "C", "F", 30, "7:05:00", "7:26:00")));
        ResultScorer.rank(l, race);
        assertEquals("A:1/1/1 B:2/2/1 C:3/1/1", places(l));
    }

    @Test
    void ties() {
        for (String rankBy : new String[]{"CHIP", "GUN"}) {
            Race race = race(2);
            race.setStringAttribute("rankBy", rankBy);
            List<ProcessedResult> l = new ArrayList<>(List.of(
                    runner(race, "A", "M", 30, "7:00:00", "7:20:00"),
                    runner(race, "B", "M", 30, "7:00:00", "7:20:00"),
                    runner(race, "C", "F", 30, "7:00:00", "7:20:00"),
                    runner(race, "D", "M", 30, "7:00:00", "7:20:01")));
            ResultScorer.rank(l, race);
            assertEquals("A:1/1/1 B:1/1/1 C:1/1/1 D:4/3/3", places(l), "ties are on unless they are turned off");

            race.setBooleanAttribute("permitTies", false);
            ResultScorer.rank(l, race);
            assertEquals("A:1/1/1 B:2/2/2 C:3/1/1 D:4/3/3", places(l));
        }
        
        // Tied by gun, not by chip
        Race race = race(2);
        race.setStringAttribute("rankBy", "GUN");
        List<ProcessedResult> l = new ArrayList<>(List.of(
                runner(race, "A", "M", 30, "7:00:10", "7:20:00"),
                runner(race, "B", "M", 30, "7:00:00", "7:20:00")));
        ResultScorer.rank(l, race);
        assertEquals(List.of(1, 1), l.stream().map(ProcessedResult::getOverall).toList());
    }

    @Test
    void segments() {
        Race race = race(3);
        Segment seg = new Segment() {
            @Override public Integer getStartSplitPosition() { return 1; }
            @Override public Integer getEndSplitPosition() { return 2; }
        };
        seg.setID(7);
        race.setSegments(new ArrayList<>(List.of(seg)));
        List<ProcessedResult> l = new ArrayList<>();
        for (String[] r : new String[][]{{"A", "M", "7:12:00", "7:20:00"}, {"B", "F", "7:10:00", "7:21:00"}, {"C", "M", "7:12:00", "7:22:00"}, {"D", "M", null, "7:19:00"}, {"E", "M", "7:13:00", null}})
            l.add(ResultScorer.score(result(r[0], "7:00:00", "7:00:00", r[3], r[2]), race, runner(r[0], r[1], 30), List.of()));
        ResultScorer.rank(l, race);
        assertEquals("D:1/1/1 A:2/2/2 B:3/1/1 C:4/3/3 E:5/4/4", places(l));
        StringBuilder s = new StringBuilder();
        l.forEach(pr -> s.append(pr.getParticipant().getBib()).append(':').append(pr.getSegmentOverallPlace(7)).append('/')
                .append(pr.getSegmentSexPlace(7)).append('/').append(pr.getSegmentAGPlace(7)).append(' '));
        assertEquals("D:null/null/null A:2/1/1 B:1/1/1 C:2/1/1 E:4/3/3", s.toString().trim());
    }

    @Test
    void onlyATimeForTheSameSplitIsReplaced() {
        TimeOverride first = adjust(TimeOverrideType.PENALTY, "0:01:00", "");
        assertFalse(adjust(TimeOverrideType.PENALTY, "0:02:00", "").replaces(first));
        assertFalse(adjust(TimeOverrideType.BONUS, "0:02:00", "").replaces(first));
        
        TimeOverride finish = adjust(TimeOverrideType.OVERRIDE, "7:24:00", "");
        finish.setSplitId(101);
        TimeOverride again = adjust(TimeOverrideType.OVERRIDE, "7:25:00", "");
        again.setSplitId(101);
        assertTrue(again.replaces(finish));
        assertFalse(again.replaces(again));
        assertFalse(again.replaces(first));
        again.setSplitId(100);
        assertFalse(again.replaces(finish));
    }

    @Test
    void unfinishedRunnersGoLast() {
        Race race = race(2);
        Participant p = runner("D", "M", 30);
        p.setStatus(Status.DQ);
        ProcessedResult dq = ResultScorer.score(result("D", "7:00:00", "7:00:00", "7:10:00"), race, p, List.of());
        List<ProcessedResult> l = new ArrayList<>(List.of(dq,
                runner(race, "N", "M", 30, "7:00:00", null),
                runner(race, "A", "M", 30, "7:00:00", "7:20:00")));
        ResultScorer.rank(l, race);
        assertEquals(List.of("A", "N", "D"), l.stream().map(r -> r.getParticipant().getBib()).toList());
    }
}
