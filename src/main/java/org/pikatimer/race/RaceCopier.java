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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.pikatimer.results.RaceOutputTarget;
import org.pikatimer.results.RaceReport;
import org.pikatimer.results.ResultsDAO;
import org.pikatimer.timing.Segment;
import org.pikatimer.timing.Split;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Makes a copy of a race with all of its settings, but without the participants 
 * and their results. 
 * 
 * WARNING: This is a huge anti-pattern. In order to copy a race and the 
 * waves/splits/awards/results/etc, we need to know a lot about the inner 
 * functioning and structure of a race and every class that the race has in order 
 * to be able to do the deep copy/clone. So if you add something to one of them, 
 * then add it here too (and to RaceCopierTest). 
 *
 * I'm sure there is a "proper" way to do this, but at this point 
 * I really don't think it is worth the brain damage. 
 */
public class RaceCopier {
    
    private static final Logger logger = LoggerFactory.getLogger(RaceCopier.class);
    
    private final RaceDAO raceDAO = RaceDAO.getInstance();
    private final Race source;
    private final Race copy = new Race();
    
    // Old to new, for whatever refers to them 
    private final Map<Integer,Split> splits = new HashMap<>();
    private final Map<String,String> awardUUIDs = new HashMap<>();
    
    private RaceCopier(Race source) {
        this.source = source;
    }
    
    public static Race copy(Race source, String name) {
        logger.debug("copyRace called for {} -> {}", source.getRaceName(), name);
        return new RaceCopier(source).copyAs(name);
    }
    
    private Race copyAs(String name) {
        // copy basic details
        // Leave the bib range alone. The same bibs can't be handed out twice.
        copy.setRaceName(name);
        copy.setRaceDistance(source.getRaceDistance());
        copy.setRaceDistanceUnits(source.getRaceDistanceUnits());
        copy.setRaceCutoff(source.getRaceCutoff());
        copy.setRaceMaxStart(source.getRaceMaxStart());
        copy.setAttributes(new HashMap<>(source.getAttributes()));

        // Save the race so we can add the waves, splits, and segments
        raceDAO.addRace(copy);
        
        copyWaves();
        copyGroups();
        copySplits();
        copySegments();
        copyAwards();
        copyReports();
        return copy;
    }
    
    private void copyWaves() {
        source.getWaves().forEach(w -> {
            Wave newWave = new Wave(copy);
            newWave.copy(w);
            newWave.setWaveAssignmentStart("");
            newWave.setWaveAssignmentEnd("");
            raceDAO.addWave(newWave);
        });
    }
    
    private void copyGroups() {
        if (source.getSexGroups() != null) {
            SexGroups newSG = new SexGroups();
            newSG.clone(source.getSexGroups());
            copy.setSexGroups(newSG);
        }
        if (source.getAgeGroups() != null) {
            AgeGroups newAG = new AgeGroups();
            newAG.clone(source.getAgeGroups());
            copy.setAgeGroups(newAG);
        }
        raceDAO.updateRace(copy);
    }
    
    private void copySplits() {
        // addSplit() sorts them, so work on a copy in case that is the same list
        List.copyOf(source.getSplits()).forEach(s -> {
            Split newSplit = new Split(copy);
            newSplit.setSplitName(s.getSplitName());
            newSplit.setSplitDistanceUnits(copy.getRaceDistanceUnits());
            newSplit.setSplitDistance(s.getSplitDistance());
            newSplit.setTimingLocation(s.getTimingLocation());
            newSplit.setPosition(s.getPosition()); 
            newSplit.setSplitMinTime(s.getSplitMinTime());
            newSplit.setSplitCutoff(s.getSplitCutoff());
            newSplit.setSplitCutoffIsRelative(s.getSplitCutoffIsRelative());
            newSplit.setMandatorySplit(s.getMandatorySplit());
            newSplit.setIgnoreTime(s.getIgnoreTime());

            raceDAO.addSplit(newSplit);
            splits.put(s.getID(), newSplit);
        });
    }
    
    private void copySegments() {
        List.copyOf(source.getSegments()).forEach(s -> {
            Segment newSegment = new Segment();
            newSegment.setRace(copy);
            newSegment.setSegmentName(s.getSegmentName());
            newSegment.setStartSplit(splits.get(s.getStartSplitID()));
            newSegment.setEndSplit(splits.get(s.getEndSplitID()));
            newSegment.setHidden(s.getHidden());
            newSegment.setUseCustomPace(s.getUseCustomPace());
            newSegment.setCustomPace(s.getCustomPace());
            
            raceDAO.updateSegment(newSegment);
            copy.addRaceSegment(newSegment);
        });
    }
    
    private void copyAwards() {
        RaceAwards newRA = new RaceAwards();
        if (source.getAwards() != null) newRA.getAttributes().putAll(source.getAwards().getAttributes());
        copy.setAwards(newRA);
        raceDAO.updateRace(copy);
        if (source.getAwards() == null) return;
        
        List.copyOf(source.getAwards().awardCategoriesProperty()).forEach(oldAC -> {
            logger.debug("Copying AwardCategory {}", oldAC.getName());
            AwardCategory newAC = new AwardCategory();
            newAC.setRaceAward(newRA); // it looks up its split or segment in there
            newAC.clone(oldAC);
            newRA.addAwardCategory(newAC);
            raceDAO.updateAwardCategory(newAC);
            awardUUIDs.put(oldAC.getUUID(), newAC.getUUID());
        });
    }
    
    private void copyReports() {
        ResultsDAO resultsDAO = ResultsDAO.getInstance();
        List.copyOf(source.getRaceReports()).forEach(rr -> {
            RaceReport newRR = new RaceReport();
            newRR.clone(rr);
            
            // The selected awards are stored by their UUID
            awardUUIDs.forEach(newRR::renameAttribute);
            copy.addRaceReport(newRR);
            resultsDAO.saveRaceReport(newRR);
            
            // now copy the targets
            List.copyOf(rr.getRaceOutputTargets()).forEach(ot -> {
                RaceOutputTarget newTarget = new RaceOutputTarget();
                newTarget.setOutputDestination(ot.getOutputDestination());
                newTarget.setOutputFilename(copyFilename(ot.getOutputFilename(), source.getRaceName(), copy.getRaceName()));
                newRR.addRaceOutputTarget(newTarget);
                resultsDAO.saveRaceReportOutputTarget(newTarget);
            });
        });
    }
    
    /** 
     * Swap the names if the old one is in there, otherwise add the new one to 
     * the end so that they don't write to the same file. 
     */
    static String copyFilename(String filename, String oldName, String newName) {
        if (filename == null) return null;
        if (!oldName.isBlank()) {
            // The names can have anything in them, like "5K (Kids)" 
            Matcher old = Pattern.compile(Pattern.quote(oldName), Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE).matcher(filename);
            if (old.find()) return old.replaceAll(Matcher.quoteReplacement(newName));
        }
        
        int dot = filename.lastIndexOf('.');
        // There may not be an extension
        if (dot <= filename.lastIndexOf('/')) dot = filename.length();
        return filename.substring(0, dot) + "_" + newName + filename.substring(dot);
    }
}
