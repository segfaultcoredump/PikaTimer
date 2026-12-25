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
package org.pikatimer.participant;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import javafx.application.Platform;
import javafx.scene.control.Alert;
import javafx.scene.control.Alert.AlertType;
import org.pikatimer.participant.rsu.RunSignUpDAO;
import org.pikatimer.race.Race;
import org.pikatimer.race.RaceDAO;
import org.pikatimer.race.Wave;
import org.pikatimer.results.ResultsDAO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Moves runners to a different event or wave, along with everything that has to 
 * happen when we do: the RunSignUp rules, saving, syncing, and their results.
 */
public class WaveAssigner {
    private static final Logger logger = LoggerFactory.getLogger(WaveAssigner.class);
    
    private record AutoAssignment(String bib, Race race) {}
    private static final Set<AutoAssignment> pending = new LinkedHashSet<>();
    
    private WaveAssigner() {}
    
    /** 
     * Take the runners out of one event and put them into a wave of the same or 
     * another event. Any other events they are in stay as they are.
     * Call this from the JavaFX thread. 
     * 
     * @return the ones that RunSignUp does not let us move
     */
    public static List<Participant> reassign(Collection<Participant> runners, Race from, Wave to) {
        return assign(runners, p -> reassigned(p.wavesObservableList(), from, to));
    }
    
    /** 
     * Put the runners into this wave and nothing else. Call this from the JavaFX thread. 
     * 
     * @return the ones that RunSignUp does not let us move
     */
    public static List<Participant> moveTo(Collection<Participant> runners, Wave to) {
        return assign(runners, p -> List.of(to));
    }
    
    /** 
     * Make sure that somebody we have seen is in the given event. This is for the
     * timing threads, the change itself is made on the JavaFX thread a bit later. 
     */
    public static void autoAssign(String bib, Race race) {
        Participant p = ParticipantDAO.getInstance().getParticipantByBib(bib);
        if (p == null || isIn(p, race)) return;
        synchronized (pending) {
            pending.add(new AutoAssignment(bib, race));
            if (pending.size() > 1) return; // already on its way
        }
        Platform.runLater(WaveAssigner::autoAssignPending);
    }
    
    private static void autoAssignPending() {
        Map<Race,Set<Participant>> batch = new LinkedHashMap<>();
        synchronized (pending) {
            pending.forEach(a -> {
                Participant p = ParticipantDAO.getInstance().getParticipantByBib(a.bib());
                if (p != null) batch.computeIfAbsent(a.race(), k -> new LinkedHashSet<>()).add(p);
            });
            pending.clear();
        }
        batch.forEach((race, runners) -> {
            if (race.getWaves().isEmpty()) return;
            Wave to = race.getWaves().get(0);
            // They may have been moved while this was waiting for its turn
            runners.removeIf(p -> isIn(p, race));
            logger.debug("Auto-assigning {} runners to {}", runners.size(), race.getRaceName());
            
            List<Participant> blocked = assign(runners, p -> autoAssigned(p.wavesObservableList(), to));
            if (!blocked.isEmpty()) logger.warn("RunSignUp does not allow us to auto-assign these bibs to {}: {}", 
                    race.getRaceName(), blocked.stream().map(Participant::getBib).collect(Collectors.joining(", ")));
        });
    }
    
    /** Tell them who is still where they were */
    public static void showBlocked(List<Participant> blocked) {
        if (blocked.isEmpty()) return;
        Alert alert = new Alert(AlertType.WARNING);
        alert.setTitle("Move Not Supported");
        alert.setHeaderText("Some participants were not moved");
        alert.setContentText("When RSU Sync is enabled, a participant can only be moved to an event that is linked to a RunSignUp event, "
                + "and can not be removed from an event they are registered for in RunSignUp. \nUse the RSU dashboard to make this change for:\n"
                + blocked.stream().map(p -> p.fullNameProperty().getValueSafe()).collect(Collectors.joining("\n")));
        alert.showAndWait();
    }
    
    static List<Wave> reassigned(Collection<Wave> waves, Race from, Wave to) {
        // There is only one wave per event
        List<Wave> result = waves.stream()
                .filter(w -> w != null && !w.getRace().equals(from) && !w.getRace().equals(to.getRace()))
                .collect(Collectors.toCollection(ArrayList::new));
        result.add(to);
        return result;
    }
    
    static List<Wave> autoAssigned(Collection<Wave> waves, Wave to) {
        long events = waves.stream().filter(Objects::nonNull).map(Wave::getRace).distinct().count();
        // In one event: they switched. In several: this is one more. 
        return events > 1 ? reassigned(waves, to.getRace(), to) : List.of(to);
    }
    
    private static boolean isIn(Participant p, Race race) {
        return p.getWaveIDs().stream().map(RaceDAO.getInstance()::getWaveByID)
                .anyMatch(w -> w != null && race.equals(w.getRace()));
    }
    
    private static List<Participant> assign(Collection<Participant> runners, Function<Participant,List<Wave>> newWaves) {
        RunSignUpDAO rsuDAO = RunSignUpDAO.getInstance();
        boolean sync = rsuDAO.isSetup().get();
        List<Participant> moved = new ArrayList<>();
        List<Participant> blocked = new ArrayList<>();
        
        runners.forEach(p -> {
            List<Wave> waves = newWaves.apply(p);
            if (new HashSet<>(waves).equals(new HashSet<>(p.wavesObservableList()))) return;
            // RSU registrations can't be removed, so the move must keep every
            // RSU registration in an event that is linked to an RSU event
            if (!rsuDAO.allowsWaveChange(p, waves)) {
                logger.debug("Not moving {}: it would drop an RSU registration", p.getBib());
                blocked.add(p);
                return;
            }
            p.setWaves(waves);
            if (sync) p.setRegSyncNeeded(Boolean.TRUE);
            moved.add(p);
        });
        
        if (!moved.isEmpty()) {
            ParticipantDAO.getInstance().updateParticipant(moved); // this also recalculates their results
            ResultsDAO.getInstance().reprocessAllCRs();
            if (sync) rsuDAO.requestPush();
        }
        return blocked;
    }
}
