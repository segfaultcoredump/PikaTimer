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
import java.util.List;
import org.pikatimer.race.Race;
import org.pikatimer.timing.Split;
import org.pikatimer.util.DurationFormatter;

/**
 * What the Results tab shows about a runner: the same places and times that the 
 * reports use, and anything that somebody should have a look at.
 * 
 * The places and times are null if there is no official finish (yet).
 */
public record Score(Integer place, Integer sexPlace, Integer agPlace, 
        Duration chip, Duration gun, String chipText, String gunText, String flags) {
    
    public static final Score NONE = new Score(null, null, null, null, null, "", "", "");
    
    static Score of(ProcessedResult pr, Race race) {
        String flags = flags(pr, race);
        if (pr.getChipFinish() == null) return new Score(null, null, null, null, null, "", "", flags);
        return new Score(pr.getOverall(), pr.getSexPlace(), pr.getAGPlace(), 
                pr.getChipFinish(), pr.getGunFinish(), 
                race.formatTime(pr.getChipFinish()), race.formatTime(pr.getGunFinish()), flags);
    }
    
    private static String flags(ProcessedResult pr, Race race) {
        List<String> flags = new ArrayList<>();
        if (pr.getEarlyStart() != null) flags.add("Started early (-" + shortTime(pr.getEarlyStart().abs()) + ")");
        if (pr.getSplitOCO()) flags.add("Over the cutoff at " + pr.getOCOSplitName());
        if (pr.getMissedSplit() != null) flags.add("Missed " + race.getSplits().stream()
                .filter(s -> pr.getMissedSplit().equals(s.getID())).map(Split::getSplitName).findFirst().orElse("a mandatory split"));
        if (pr.getPenalty()) flags.add("Penalty " + shortTime(pr.getPenaltyTime()));
        if (pr.getBonus()) flags.add("Bonus " + shortTime(pr.getBonusTime()));
        if (pr.getNeedsReview()) flags.add("Needs review: no time next to an ignored split");
        return String.join(", ", flags);
    }
    
    private static String shortTime(Duration d) {
        return DurationFormatter.durationToString(d, "HH:MM:ss"); // 30 seconds are 0:00:30 and not just 30
    }
}
