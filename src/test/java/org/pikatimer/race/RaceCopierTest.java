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
package org.pikatimer.race;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pikatimer.results.RaceOutputTarget;
import org.pikatimer.results.RaceReport;
import org.pikatimer.results.ResultsDAO;
import org.pikatimer.timing.Segment;
import org.pikatimer.timing.Split;
import org.pikatimer.timing.TimingDAO;
import org.pikatimer.timing.TimingLocation;
import org.pikatimer.util.HibernateUtilTest;
import org.pikatimer.util.Pace;
import org.pikatimer.util.Unit;

public class RaceCopierTest {

    private static Race source;

    @BeforeAll
    static void createRace() throws Exception {
        HibernateUtilTest.openTestEvent();
        RaceDAO dao = RaceDAO.getInstance();
        TimingLocation start = new TimingLocation();
        start.setLocationName("Start");
        TimingLocation finish = new TimingLocation();
        finish.setLocationName("Finish");
        // The same order as in the app: the races look up their locations when they load 
        TimingDAO.getInstance().listTimingLocations();
        TimingDAO.getInstance().addTimingLocation(start);
        TimingDAO.getInstance().addTimingLocation(finish);
        dao.listRaces();

        Race r = new Race();
        r.setRaceName("5K (Kids)");
        r.setRaceDistance(new BigDecimal("5"));
        r.setRaceDistanceUnits(Unit.KILOMETERS);
        r.setBibStart("1");
        r.setBibEnd("99");
        r.setAgeGroups(new AgeGroups());
        r.getAgeGroups().setUseCustomIncrements(true);
        AgeGroupIncrement agi = new AgeGroupIncrement();
        agi.setStartAge(12);
        r.getAgeGroups().addCustomIncrement(agi);
        SexGroups sg = new SexGroups();
        sg.addSexCode(new SexCode("F", "Girls"));
        sg.addSexCode(new SexCode("M", "Boys"));
        r.setSexGroups(sg);
        r.setAwards(new RaceAwards());
        r.setStringAttribute("rankBy", "GUN");
        dao.addRace(r);

        Wave w = new Wave(r);
        w.setWaveName("Wave 1");
        w.setWaveStart("08:30:00");
        w.setWaveAssignmentStart("1");
        w.setWaveAssignmentEnd("99");
        dao.addWave(w);

        split(r, "Start", "0", start);
        split(r, "Finish", "5", finish);
        Split turn = split(r, "Turn", "2.5", finish);
        turn.setSplitMinTime(Duration.ofMinutes(4).toNanos());
        turn.setSplitCutoff(Duration.ofHours(38).toNanos());
        turn.setSplitCutoffIsRelative(false);
        turn.setMandatorySplit(true);
        turn.setIgnoreTime(true);
        dao.updateSplit(turn);

        Segment seg = new Segment();
        seg.setRace(r);
        seg.setSegmentName("Out");
        seg.setStartSplit(r.getSplits().get(0));
        seg.setEndSplit(turn);
        seg.setHidden(true);
        seg.setUseCustomPace(true);
        seg.setCustomPace(Pace.KPH);
        dao.updateSegment(seg);
        r.addRaceSegment(seg);

        AwardCategory ac = new AwardCategory();
        ac.setName("Fastest Out");
        ac.setType(AwardCategoryType.CUSTOM);
        ac.setRaceAward(r.getAwards());
        ac.setTimingPointType("SEGMENT");
        ac.setTimingPointID(seg.getID());
        ac.addCustomDepth(new AwardDepth());
        ac.setFiltered(true);
        ac.addFilter(new AwardFilter("age", "<", "12"));
        r.getAwards().addAwardCategory(ac);
        dao.updateAwardCategory(ac);

        RaceReport rr = new RaceReport();
        rr.setBooleanAttribute(ac.getUUID(), true);
        r.addRaceReport(rr);
        ResultsDAO.getInstance().saveRaceReport(rr);
        RaceOutputTarget t = new RaceOutputTarget();
        t.setOutputFilename("results/5k (kids).txt");
        rr.addRaceOutputTarget(t);
        ResultsDAO.getInstance().saveRaceReportOutputTarget(t);

        // Read it back, the way it is after the file was opened
        dao.refreshRaceList();
        source = dao.listRaces().get(0);
        assertNotSame(r, source);
    }

    private static Split split(Race r, String name, String distance, TimingLocation l) {
        Split s = new Split(r);
        s.setSplitName(name);
        s.setSplitDistanceUnits(Unit.KILOMETERS);
        s.setSplitDistance(new BigDecimal(distance));
        s.setTimingLocation(l);
        RaceDAO.getInstance().addSplit(s);
        return s;
    }

    @Test
    void copy() {
        RaceCopier.copy(source, "10K $1");
        // What counts is what is in there the next time the file is opened
        RaceDAO.getInstance().refreshRaceList();
        List<Race> races = RaceDAO.getInstance().listRaces();
        assertEquals(2, races.size());
        Race old = races.get(0);
        Race r = races.get(1);
        assertEquals("10K $1", r.getRaceName());
        assertTrue(r.rankByGun());
        assertEquals("", r.getBibStart());

        assertEquals(1, r.getWaves().size());
        assertEquals("08:30:00", r.getWaves().get(0).getWaveStart());
        assertEquals("", r.getWaves().get(0).getWaveAssignmentStart());
        assertEquals("1", old.getWaves().get(0).getWaveAssignmentStart());

        assertEquals(List.of("Start", "Turn", "Finish"), r.getSplits().stream().map(Split::getSplitName).toList());
        Split turn = r.getSplits().get(1);
        assertNotEquals(old.getSplits().get(1).getID(), turn.getID());
        assertEquals(Duration.ofMinutes(4), turn.splitMinTimeDuration());
        assertEquals(Duration.ofHours(38), turn.splitCutoffDuration());
        assertFalse(turn.getSplitCutoffIsRelative());
        assertTrue(turn.getMandatorySplit());
        assertTrue(turn.getIgnoreTime());

        assertEquals(1, old.getSegments().size());
        assertEquals(1, r.getSegments().size());
        Segment seg = r.getSegments().get(0);
        assertEquals("Out", seg.getSegmentName());
        assertEquals(r.getSplits().get(0).getID(), seg.getStartSplitID());
        assertEquals(turn.getID(), seg.getEndSplitID());
        assertTrue(seg.getHidden());
        assertTrue(seg.getUseCustomPace());
        assertEquals(Pace.KPH, seg.getCustomPace());

        assertEquals("Girls", r.getSexGroups().getLabelFromCode("F"));
        assertEquals(1, r.getAgeGroups().ageGroupIncrementProperty().size());

        assertEquals(1, r.getAwards().awardCategoriesProperty().size());
        AwardCategory ac = r.getAwards().awardCategoriesProperty().get(0);
        assertEquals(seg.getID(), ac.getTimingPointID());
        assertEquals("SEGMENT", ac.getTimingPointType());
        assertEquals(1, ac.filtersProperty().size());
        assertEquals(1, ac.customDepthProperty().size());

        assertEquals(1, r.getRaceReports().size());
        RaceReport rr = r.getRaceReports().get(0);
        assertEquals(Boolean.TRUE, rr.getBooleanAttribute(ac.getUUID()));
        assertEquals(List.of("results/10K $1.txt"), rr.getRaceOutputTargets().stream().map(RaceOutputTarget::getOutputFilename).toList());
        assertEquals(List.of("results/5k (kids).txt"), old.getRaceReports().get(0).getRaceOutputTargets().stream().map(RaceOutputTarget::getOutputFilename).toList());
    }

    @Test
    void filenames() {
        assertEquals("10K_awards.html", RaceCopier.copyFilename("5K_awards.html", "5k", "10K"));
        assertEquals("overall_10K.txt", RaceCopier.copyFilename("overall.txt", "5K", "10K"));
        assertEquals("overall_10K", RaceCopier.copyFilename("overall", "5K", "10K"));
        assertEquals("2026.results/overall_10K", RaceCopier.copyFilename("2026.results/overall", "5K", "10K"));
    }
}
