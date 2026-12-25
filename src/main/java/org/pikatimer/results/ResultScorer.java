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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.commons.lang3.ObjectUtils;
import org.pikatimer.participant.Participant;
import org.pikatimer.race.Race;
import org.pikatimer.timing.Split;
import org.pikatimer.timing.TimeOverride;
import org.pikatimer.timing.TimeOverrideType;
import org.pikatimer.util.DurationFormatter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Turns the times of a Result into the official ones and hands out the places. 
 * Shared by the reports, the course records, and the Results tab so that they
 * all agree. Like the ResultCalculator, this does no lookups of its own. 
 */
public class ResultScorer {
    private static final Logger logger = LoggerFactory.getLogger(ResultScorer.class);

    /**
     * Chip and gun time, splits, segments, cutoffs, penalties and bonuses for one runner. 
     */
    public static ProcessedResult score(Result res, Race race, Participant participant, List<TimeOverride> overrides){
        ProcessedResult pr = new ProcessedResult();
        List<Split> splits = race.getSplits();
        int splitSize = splits.size();
        pr.rankByGun = race.rankByGun();
                        
        // Link in the participant
        pr.setParticipant(participant);
        // Set the AG code (e.g. M30-34) (age and gender are set automagically)
        pr.setAge(participant.getAge());
        pr.setAGCode(race.getAgeGroups().ageToAGString(pr.getAge()));

        // set the start and wave start times
        Duration chipStartTime = res.getStartDuration();
        Duration waveStartTime = res.getWaveStartDuration();
        pr.setChipStartTime(chipStartTime);
        pr.setWaveStartTime(waveStartTime);

        // by definition, you cross the start line at zero seconds
        pr.setSplit(1, Duration.ZERO);

        // if they are DQ'ed then we don't care what their time is
        if (participant.getDQ()) return pr;

        // Set the splits
        Duration paused = Duration.ZERO;
        for (int i = 2; i <  splitSize ; i++) {
            Split split = splits.get(i-1);
            Duration time = res.getSplitTime(i);
            
            if (split.getIgnoreTime()) {
                Duration previous = i == 2 ? chipStartTime : res.getSplitTime(i-1);
                if (!time.isZero() && !previous.isZero()) paused = paused.plus(time.minus(previous));
                // We don't know how much to take off. Leave the time alone and let somebody decide. 
                else if (seenAfter(res, previous.isZero() ? i - 1 : i, splitSize)) pr.needsReview = true;
            }
            if (! time.isZero()) { 
                pr.setSplit(i, time.minus(chipStartTime).minus(paused));
                pr.setSplitTOD(i, time);
            }

            // Is this a mandatory split that we are missing?
            if (split.getMandatorySplit() && (pr.getSplit(i) == null || pr.getSplit(i).isZero())){
                // Mandatory split: Stop right here
                if (seenAfter(res, i, splitSize)) pr.missedSplit = split.getID();
                return pr;
            }
            // Check to see if we are over a cutoff for this split. 
            // It is either the time since the start or the time of day. 
            if (! time.isZero() && !Duration.ZERO.equals(split.splitCutoffDuration())){
                Duration cutoffTime = split.getSplitCutoffIsRelative() ? pr.getSplit(i) : time;
                if (cutoffTime.compareTo(split.splitCutoffDuration()) > 0 ) {
                    pr.oco = true;
                    pr.ocoSplit = split.getID();
                    pr.ocoSplitName = split.getSplitName();
                    pr.ocoTime = cutoffTime;
                    pr.ocoCutoffTime = split.splitCutoffDuration();
                    return pr;
                }
            }
        }

        // Set the finish times unless they are a DNF
        if(res.getFinishDuration() != null && ! res.getFinishDuration().isZero() && ! participant.getDNF()){
            pr.setChipFinish(res.getFinishDuration().minus(chipStartTime).minus(paused));
            pr.setGunFinish(res.getFinishDuration().minus(waveStartTime).minus(paused));
            pr.setSplit(splitSize, pr.getChipFinish());
            pr.setFinishTOD(res.getFinishDuration().minusDays(res.getFinishDuration().toDays()));
            applyAdjustments(pr, overrides);
        }

        // set the segment times unless they are a DNF
        if (!participant.getDNF()) race.getSegments().forEach(seg -> {
            logger.trace("Processing segment " + seg.getSegmentName());
            if (pr.getSplit(seg.getEndSplitPosition()) != null && pr.getSplit(seg.getStartSplitPosition()) != null) {
                pr.setSegmentTime(seg.getID(), pr.getSplit(seg.getEndSplitPosition()).minus(pr.getSplit(seg.getStartSplitPosition())));
            }
        });
        
        pr.setCourseRecords(res.getCourseRecords());

        return pr;
    }
    
    /** Is there a time for any of the splits after this one, or a finish? */
    private static boolean seenAfter(Result res, int position, int splitSize) {
        if (res.getFinishDuration() != null && !res.getFinishDuration().isZero()) return true;
        for (int i = position + 1; i < splitSize; i++) if (!res.getSplitTime(i).isZero()) return true;
        return false;
    }
    
    /** Bonus and penalty times. There can be any number of them. */
    private static void applyAdjustments(ProcessedResult pr, List<TimeOverride> overrides) {
        List<TimeOverride> adjustments = overrides.stream().filter(o -> !TimeOverrideType.OVERRIDE.equals(o.getOverrideType())).toList();
        if (adjustments.isEmpty()) return;
        
        for (TimeOverride o: adjustments) {
            Duration time = Duration.ofNanos(o.getTimestampLong());
            if (TimeOverrideType.PENALTY.equals(o.getOverrideType())){
                pr.penalty = true;
                pr.penaltyTime = pr.penaltyTime.plus(time);
            } else if (TimeOverrideType.BONUS.equals(o.getOverrideType())){
                pr.bonus = true;
                pr.bonusTime = pr.bonusTime.plus(time);
            } 
        }
        pr.bonusPenaltyNote = adjustments.stream().map(o -> o.getNote()).filter(n -> !n.isBlank()).collect(Collectors.joining("; "));
        
        pr.rawChipFinishTime = pr.getChipFinish();
        pr.rawGunFinishTime = pr.getGunFinish();
        pr.setChipFinish(pr.getChipFinish().plus(pr.getAdjustment()));
        pr.setGunFinish(pr.getGunFinish().plus(pr.getAdjustment()));
    }
    
    /**
     * Sort the results and set the overall, sex, and age group places for the 
     * event and for each of its segments. 
     */
    public static void rank(List<ProcessedResult> results, Race race) {
        // How a time is shown. Two that look the same are a tie, if those are on. 
        String dispFormat = race.getStringAttribute("TimeDisplayFormat");
        String roundMode = race.getStringAttribute("TimeRoundingMode");
        boolean ties = race.permitTies() && dispFormat != null;
        Function<Duration,String> shownAs = d -> d == null ? null : DurationFormatter.durationToString(d, dispFormat, roundMode);
        
        race.getSegments().forEach(seg -> {
            results.sort((p1, p2) -> ObjectUtils.compare(p1.getSegmentTime(seg.getID()), p2.getSegmentTime(seg.getID())));
            assignPlaces(results.stream().filter(pr -> pr.getSegmentTime(seg.getID()) != null).toList(), 
                    pr -> ties ? shownAs.apply(pr.getSegmentTime(seg.getID())) : null, 
                    (pr, places) -> {
                        pr.setSegmentOverallPlace(seg.getID(), places.overall());
                        pr.setSegmentSexPlace(seg.getID(), places.sex());
                        pr.setSegmentAGPlace(seg.getID(), places.ageGroup());
                    });
        });
        
        // sort it by finish, then last completed split
        results.sort(null); // ProcessedResult implements the Comparable interface
        assignPlaces(results, pr -> ties ? shownAs.apply(pr.getRankTime()) : null, 
                (pr, places) -> {
                    pr.setOverall(places.overall());
                    pr.setSexPlace(places.sex());
                    pr.setAGPlace(places.ageGroup());
                });
    }
    
    private record Places(int overall, int sex, int ageGroup) {}
    private interface PlaceSetter { void set(ProcessedResult pr, Places places); }
    
    /**
     * @param results in order
     * @param tieKey two in a row with the same key share a place. Null if it can't be a tie. 
     */
    private static void assignPlaces(List<ProcessedResult> results, Function<ProcessedResult,String> tieKey, PlaceSetter setter) {
        Map<String,Integer> counts = new HashMap<>();
        // The place of the first one of the current tie, for each group
        Map<String,Integer> tied = new HashMap<>();
        String last = null;
        
        for (ProcessedResult pr: results) {
            String key = tieKey.apply(pr);
            if (key == null || !key.equals(last)) tied.clear();
            last = key;
            
            int[] places = new int[3];
            String[] groups = {"overall", "sex:" + pr.getSex(), "ag:" + pr.getSex() + pr.getAGCode()};
            for (int g = 0; g < groups.length; g++) {
                int next = counts.merge(groups[g], 1, Integer::sum);
                places[g] = tied.computeIfAbsent(groups[g], k -> next);
            }
            setter.set(pr, new Places(places[0], places[1], places[2]));
        }
    }
}
