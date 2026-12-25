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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pikatimer.participant.Participant;
import org.pikatimer.results.ProcessedResult;
import org.pikatimer.results.Result;
import org.pikatimer.results.ResultScorer;
import org.pikatimer.timing.Split;

public class RaceAwardsTest {

    private Race race;
    private RaceAwards awards;
    private AwardCategory overall;
    private final List<ProcessedResult> results = new ArrayList<>();

    @BeforeEach
    void setup() {
        race = new Race();
        race.setID(1);
        race.setRaceCutoff(0L);
        race.setAgeGroups(new AgeGroups());
        race.setSplits(new ArrayList<>(List.of(split(1), split(2), split(3))));
        race.setStringAttribute("TimeDisplayFormat", "[HH:]MM:ss");
        race.setStringAttribute("TimeRoundingMode", "Down");
        SexGroups sg = new SexGroups();
        sg.addSexCode(new SexCode("F", "Female"));
        sg.addSexCode(new SexCode("M", "Male"));
        sg.addSexCode(new SexCode("X", "Non-Binary"));
        race.setSexGroups(sg);
        awards = new RaceAwards();
        race.setAwards(awards);
        overall = category("Overall", AwardCategoryType.OVERALL, 2);
    }

    private static Split split(int position) {
        Split s = new Split();
        s.setID(100 + position);
        s.setPosition(position);
        return s;
    }

    private AwardCategory category(String name, AwardCategoryType type, int depth) {
        AwardCategory ac = new AwardCategory();
        ac.setName(name);
        ac.setType(type);
        ac.setDepth(depth);
        ac.setRaceAward(awards);
        awards.addAwardCategory(ac);
        return ac;
    }

    /** Bib, sex, age, minutes and seconds to the finish. The split is half way. */
    private Participant finisher(String bib, String sex, int age, int minutes, int seconds) {
        Participant p = new Participant("Runner", bib);
        p.setBib(bib);
        p.setSex(sex);
        p.setAge(age);
        Duration time = Duration.ofMinutes(minutes).plusSeconds(seconds);
        Result r = new Result();
        r.setBib(bib);
        r.setRaceID(1);
        r.setStartDuration(Duration.ofHours(7));
        r.setWaveStartDuration(Duration.ofHours(7));
        r.setSplitTime(2, Duration.ofHours(7).plus(time.dividedBy(2)));
        r.setFinishDuration(Duration.ofHours(7).plus(time));
        results.add(ResultScorer.score(r, race, p, List.of()));
        return p;
    }

    /** "Female: 1=A 2=B" */
    private String winners(AwardCategory ac) {
        Map<AwardCategory,Map<String,List<AwardWinner>>> all = awards.getAwardWinners(results);
        StringBuilder s = new StringBuilder();
        new TreeMap<>(all.get(ac)).forEach((cat, l) -> {
            s.append(cat).append(':');
            l.forEach(w -> s.append(' ').append(w.awardPlace).append('=').append(w.participant.getBib()));
            s.append("; ");
        });
        return s.toString().trim();
    }

    private void field() {
        finisher("m1", "M", 30, 16, 0);
        finisher("m2", "M", 30, 17, 0);
        finisher("m3", "M", 30, 18, 0).setAwardSexOverride("F");
        finisher("x1", "X", 30, 19, 0).setAwardSexOverride("M");
        finisher("f1", "F", 30, 20, 0);
        finisher("f2", "F", 30, 21, 0);
        finisher("x2", "X", 30, 22, 0);
    }

    @Test
    void sexOverride() {
        field();
        overall.setDepth(10);
        race.getSexGroups().setHandling(SexHandling.OFI);
        assertEquals("Female: 1=m3 2=f1 3=f2; Open: 1=m1 2=m2 3=m3 4=x1 5=f1 6=f2 7=x2;", winners(overall));
        race.getSexGroups().setHandling(SexHandling.OFE);
        assertEquals("Female: 1=m3 2=f1 3=f2; Open: 1=m1 2=m2 3=x1 4=x2;", winners(overall));
        race.getSexGroups().setHandling(SexHandling.ALL);
        assertEquals("Female: 1=m3 2=f1 3=f2; Male: 1=m1 2=m2 3=x1; Non-Binary: 1=x2;", winners(overall));
        race.getSexGroups().setHandling(SexHandling.MF);
        assertEquals("Female: 1=m3 2=f1 3=f2; Male: 1=m1 2=m2 3=x1;", winners(overall));
    }

    @Test
    void lowerCaseSexOverride() {
        race.getSexGroups().setHandling(SexHandling.MF);
        finisher("m1", "M", 30, 16, 0).setAwardSexOverride(" f ");
        assertEquals("Female: 1=m1;", winners(overall));
    }

    @Test
    void sexOverrideDoesNotChangeTheRaceResults() {
        field();
        ResultScorer.rank(results, race);
        ProcessedResult m3 = results.stream().filter(r -> r.getParticipant().getBib().equals("m3")).findFirst().get();
        assertEquals("M", m3.getSex());
        assertEquals(3, m3.getSexPlace());
        assertEquals(3, m3.getAGPlace());
    }

    @Test
    void customAwardBySex() {
        field();
        race.getSexGroups().setHandling(SexHandling.MF);
        AwardCategory custom = category("Custom", AwardCategoryType.CUSTOM, 10);
        overall.setPull(false);
        custom.setSubdivided(true);
        custom.subDivideProperty().add("sex-gender");
        custom.updateSubdivideList();
        // x2 is not in the running for a M/F award
        assertEquals("Female: 1=m3 2=f1 3=f2; Male: 1=m1 2=m2 3=x1;", winners(custom));

        custom.setSubdivided(false);
        custom.setFiltered(true);
        custom.addFilter(new AwardFilter("sex-gender", "=", "F"));
        assertEquals(": 1=m3 2=f1 3=f2;", winners(custom));
    }

    @Test
    void ineligibleRunnerDoesNotUseUpAPlace() {
        finisher("1", "M", 30, 16, 0).setAwardEligible(false);
        finisher("2", "M", 30, 17, 0);
        finisher("3", "M", 30, 18, 0);
        finisher("4", "M", 30, 19, 0);
        assertEquals("Open: 1=2 2=3;", winners(overall));
        ResultScorer.rank(results, race);
        assertEquals(1, results.get(0).getOverall(), "still the first one over the line");
        assertEquals("1", results.get(0).getParticipant().getBib());
    }

    @Test
    void winnersArePulled() {
        AwardCategory ag = category("AG", AwardCategoryType.AGEGROUP, 1);
        overall.setDepth(1);
        finisher("1", "M", 30, 16, 0);
        finisher("2", "M", 31, 17, 0);
        finisher("3", "M", 50, 18, 0);
        assertEquals("Open 30-34: 1=2; Open 50-54: 1=3;", winners(ag));
        overall.setPull(false);
        assertEquals("Open 30-34: 1=1; Open 50-54: 1=3;", winners(ag));
    }

    @Test
    void ties() {
        finisher("1", "M", 30, 16, 0);
        finisher("2", "M", 30, 16, 0);
        finisher("3", "M", 30, 17, 0);
        finisher("4", "M", 30, 17, 0);
        finisher("5", "M", 30, 17, 0);
        finisher("6", "M", 30, 18, 0);
        overall.setDepth(4);
        assertEquals("Open: 1=1 1=2 3=3 3=4 3=5;", winners(overall), "everybody who ties for the last one gets it");
        awards.getAwardWinners(results).get(overall).get("Open").forEach(w -> {
            assertEquals(w.processedResult.getChipFinish(), w.awardTime);
            assertTrue(w.tie);
        });

        race.setBooleanAttribute("permitTies", false);
        assertEquals("Open: 1=1 2=2 3=3 4=4;", winners(overall));
    }

    @Test
    void customAwardAtASplit() {
        AwardCategory custom = category("Halfway", AwardCategoryType.CUSTOM, 1);
        overall.setPull(false);
        custom.setTimingPointType("SPLIT");
        custom.setTimingPointID(102);
        finisher("1", "M", 30, 16, 0);
        finisher("2", "M", 30, 16, 0);
        finisher("3", "M", 30, 20, 0);
        assertEquals(": 1=1 1=2;", winners(custom));
        awards.getAwardWinners(results).get(custom).get("").forEach(w -> assertEquals(Duration.ofMinutes(8), w.awardTime));
    }

    @Test
    void customFiltersOnlyApplyWhenTheyAreOn() {
        AwardCategory custom = category("Custom", AwardCategoryType.CUSTOM, 10);
        overall.setPull(false);
        finisher("1", "M", 30, 16, 0);
        finisher("2", "F", 50, 17, 0);
        custom.addFilter(new AwardFilter("age", ">=", "40"));
        custom.subDivideProperty().add("sex-gender");
        custom.updateSubdivideList();
        custom.setFiltered(false);
        custom.setSubdivided(false);
        assertEquals(": 1=1 2=2;", winners(custom));
        custom.setFiltered(true);
        assertEquals(": 1=2;", winners(custom));
        custom.setSubdivided(true);
        assertEquals("Female: 1=2; Open: 1=2;", winners(custom));
        winners(custom);
        assertEquals(1, custom.filtersProperty().size(), "nothing gets added to the saved filters");
        assertEquals(1, custom.getFilterList().size());
    }

    @Test
    void filterOnACustomAttribute() {
        Participant yes = finisher("1", "M", 30, 16, 0);
        yes.setCustomAttribute(5, "12");
        Participant no = finisher("2", "M", 30, 17, 0);
        no.setCustomAttribute(5, "7");
        AwardFilter f = new AwardFilter("5", ">=", "10");
        assertTrue(f.filter(yes, race));
        assertEquals(false, f.filter(no, race));
        assertEquals(false, new AwardFilter("5", "=", "10").filter(yes, race));
        assertTrue(new AwardFilter("5", "=", "7").filter(no, race));
    }

    @Test
    void oldSettings() {
        RaceAwards ra = new RaceAwards();
        Race r = new Race();
        r.setAgeGroups(new AgeGroups());
        r.setAwards(ra);
        ra.getAttributes().put("OverallMaleDepth", "5");
        ra.getAttributes().put("MastersMaleDepth", "2");
        ra.getAttributes().put("AGMaleDepth", "4");
        ra.createDefaultCategories();
        assertEquals(List.of(5, 2, 4), ra.awardCategoriesProperty().stream().map(AwardCategory::getDepth).toList());
    }
}
