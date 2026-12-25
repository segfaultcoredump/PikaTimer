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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javafx.application.Platform;
import org.pikatimer.race.Race;
import org.pikatimer.race.RaceDAO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps the places and official times on the Results tab up to date. 
 * 
 * A single runner can move everybody behind them, so an event is always scored 
 * as a whole. That is done in the background, a moment after something changed. 
 */
public class LiveScores {
    private static final Logger logger = LoggerFactory.getLogger(LiveScores.class);
    
    // Changes that come in while we wait are taken care of in one go
    private static final long DELAY_MILLIS = 1000;
    
    private static class Watched {
        final Runnable updated;
        final AtomicBoolean waiting = new AtomicBoolean(false);
        volatile long tookMillis = 0;
        
        Watched(Runnable updated) {
            this.updated = updated;
        }
    }
    
    private static final Map<Integer,Watched> watched = new ConcurrentHashMap<>();
    private static final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread t = new Thread(task, "Thread-LiveScores");
        t.setDaemon(true);
        t.setPriority(1);
        return t;
    });
    
    private LiveScores() {}
    
    /** 
     * Somebody is looking at this event, so keep it up to date from now on.
     * @param updated called on the JavaFX thread every time the scores have changed 
     */
    public static void watch(Race race, Runnable updated) {
        watched.put(race.getID(), new Watched(updated));
        request(race.getID());
    }
    
    /** Something changed that could make a difference. This may be called from any thread. */
    public static void request(Integer raceID) {
        Watched w = watched.get(raceID);
        if (w == null || !w.waiting.compareAndSet(false, true)) return;
        // Leave some room for the actual timing if this is a lot of work
        executor.schedule(() -> update(raceID, w), Math.max(DELAY_MILLIS, 5 * w.tookMillis), TimeUnit.MILLISECONDS);
    }
    
    private static void update(Integer raceID, Watched w) {
        w.waiting.set(false); // Whatever changes from here on is for the next one
        try {
            Race race = RaceDAO.getInstance().getRaceByID(raceID);
            if (race == null) { // it was removed
                watched.remove(raceID, w);
                return;
            }
            
            long started = System.nanoTime();
            ResultsDAO resultsDAO = ResultsDAO.getInstance();
            Map<String,Score> scores = new HashMap<>();
            resultsDAO.scoreRace(race).forEach(pr -> scores.put(pr.getParticipant().getBib(), Score.of(pr, race)));
            w.tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            logger.debug("Scored {} results of {} in {}ms", scores.size(), race.getRaceName(), w.tookMillis);
            
            Platform.runLater(() -> {
                resultsDAO.getResults(raceID).forEach(r -> r.scoreProperty().set(scores.getOrDefault(r.getBib(), Score.NONE)));
                w.updated.run();
            });
        } catch (Exception ex) {
            logger.error("Unable to update the scores for event {}", raceID, ex);
        }
    }
}
