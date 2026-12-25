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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import org.junit.jupiter.api.Test;
import org.pikatimer.race.Race;
import static org.pikatimer.results.ResultCalculatorTest.t;
import static org.pikatimer.results.ResultScorerTest.adjust;
import static org.pikatimer.results.ResultScorerTest.race;
import static org.pikatimer.results.ResultScorerTest.result;
import static org.pikatimer.results.ResultScorerTest.score;
import org.pikatimer.timing.TimeOverrideType;

public class ScoreTest {

    @Test
    void timesAndPlaces() {
        Race race = race(2);
        ProcessedResult pr = score(race, result("1", "7:00:00", "7:00:20", "7:24:10"));
        ResultScorer.rank(new ArrayList<>(List.of(pr)), race);
        Score s = Score.of(pr, race);
        assertEquals(1, s.place());
        assertEquals(1, s.sexPlace());
        assertEquals(1, s.agPlace());
        assertEquals("23:50", s.chipText());
        assertEquals("24:10", s.gunText());
        assertEquals("", s.flags());
        // Different format, so there is something to update
        race.setStringAttribute("TimeDisplayFormat", "HH:MM:ss");
        assertNotEquals(s, Score.of(pr, race));
    }

    @Test
    void noPlaceWithoutFinish() {
        Race race = race(3);
        ProcessedResult pr = score(race, result("1", "7:00:00", "7:00:20", null, "7:10:00"));
        ResultScorer.rank(new ArrayList<>(List.of(pr)), race);
        assertEquals(Score.NONE, Score.of(pr, race));
    }

    @Test
    void flags() {
        Race race = race(3);
        ProcessedResult pr = score(race, result("1", "7:40:00", "7:40:00", "8:20:00", "8:00:00"),
                adjust(TimeOverrideType.PENALTY, "0:02:00", ""), adjust(TimeOverrideType.BONUS, "0:00:30", ""));
        pr.earlyStart = t("0:39:30").negated();
        assertEquals("Started early (-0:39:30), Penalty 0:02:00, Bonus 0:00:30", Score.of(pr, race).flags());
    }

    @Test
    void cutoffAndMissedSplit() {
        Race race = race(3);
        race.getSplits().get(1).setSplitCutoff(t("0:15:00").toNanos());
        Score s = Score.of(score(race, result("1", "7:00:00", "7:00:00", "7:40:00", "7:20:00")), race);
        assertEquals("Over the cutoff at Split 2", s.flags());
        assertNull(s.place());

        race = race(3);
        race.getSplits().get(1).setMandatorySplit(true);
        assertEquals("Missed Split 2", Score.of(score(race, result("1", "7:00:00", "7:00:00", "7:40:00")), race).flags());
    }
}
