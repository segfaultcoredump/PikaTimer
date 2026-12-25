/* 
 * Copyright (C) 2017 John Garner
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

import org.pikatimer.participant.Participant;
import org.pikatimer.participant.ParticipantDAO;
import org.pikatimer.participant.Status;
import org.pikatimer.race.CourseRecord;
import org.pikatimer.race.Race;
import org.pikatimer.race.RaceDAO;
import org.pikatimer.race.Wave;
import org.pikatimer.timing.TimeOverride;
import org.pikatimer.timing.TimeOverrideType;
import org.pikatimer.timing.TimingDAO;
import org.pikatimer.util.DurationFormatter;
import org.pikatimer.util.FxBulk;
import org.pikatimer.util.HTTPServices;
import org.pikatimer.util.HibernateUtil;
import static java.lang.Boolean.FALSE;
import static java.lang.Boolean.TRUE;
import java.time.Duration;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import java.util.stream.Collectors;
import javafx.application.Platform;
import javafx.beans.property.BooleanProperty;
import javafx.beans.property.ReadOnlyBooleanProperty;
import javafx.beans.property.ReadOnlyBooleanWrapper;
import javafx.beans.property.SimpleBooleanProperty;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.concurrent.Task;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 *
 * @author jcgarner
 */
public class ResultsDAO {
    private static final Logger logger = LoggerFactory.getLogger(ResultsDAO.class);
    
    private static final BlockingQueue<String> resultsQueue = new ArrayBlockingQueue(100000);
    // Not a bib. Everything that was queued before it is saved when this comes up. 
    private static final String RECALCULATED = "\u0000recalculated";
    private volatile Runnable whenRecalculated = () -> {};
    private static final BlockingQueue<Result> checkForCRQueue = new ArrayBlockingQueue(100000);
    private Map<Integer,ObservableList<Result>> raceResultsMap;
    // What is currently in each race's ObservableList. Only touched on the JavaFX thread.
    private final Map<Integer,Set<Result>> raceResultsMembers = new HashMap<>();
    
    // Released once the stored results are in the resultsMap
    private final CountDownLatch resultsLoaded = new CountDownLatch(1);
    // What did not make it into the database so far. Only touched by the results thread.
    private List<Result> unsavedResults = List.of();
    
    private final Map<Integer,PendingReports> pendingReports = new HashMap<>();
    private final Map<Integer,ExecutorService> reportExecutors = new HashMap<>();
    
    // How long to keep collecting bibs for one pass while a bulk change is still arriving
    private static final long MAX_SETTLE_MILLIS = 2000;
    
    private static final AtomicInteger busyCount = new AtomicInteger();
    private static final ReadOnlyBooleanWrapper busy = new ReadOnlyBooleanWrapper(false);
    
    // A result that just went through processBib, the times it ended up with, 
    // and if those times differ from what it had before. 
    private record ProcessedBib(Result result, Result.TimeSnapshot times, boolean changed) {}
    private static final Map<String,Map<Integer,Result>> resultsMap = new ConcurrentHashMap<>(); 
    private static final TimingDAO timingDAO = TimingDAO.getInstance();
    private static final ParticipantDAO participantDAO = ParticipantDAO.getInstance();
    private static final RaceDAO raceDAO = RaceDAO.getInstance();
    private static final ObservableList<ReportDestination> reportDestinationList = FXCollections.observableArrayList(ReportDestination.extractor());
    
    private static final BooleanProperty reportDestinationListInitialized = new SimpleBooleanProperty(FALSE);
        
    /**
    * SingletonHolder is loaded on the first execution of Singleton.getInstance() 
    * or the first access to SingletonHolder.INSTANCE, not before.
    */
    private static class SingletonHolder { 
            private static final ResultsDAO INSTANCE = new ResultsDAO();
    }

    public static ResultsDAO getInstance() {
            return SingletonHolder.INSTANCE;
    }
    
    public BlockingQueue<String> getResultsQueue(){
        return resultsQueue;
    }
    
    /**
     * True while a large recalculation is being worked on, so the UI can say so.
     */
    public ReadOnlyBooleanProperty busyProperty(){
        return busy.getReadOnlyProperty();
    }
    public void beginBusy(){
        if (busyCount.getAndIncrement() == 0) Platform.runLater(() -> busy.set(busyCount.get() > 0));
    }
    public void endBusy(){
        if (busyCount.decrementAndGet() == 0) Platform.runLater(() -> busy.set(busyCount.get() > 0));
    }
    
    public synchronized ObservableList<Result> getResults(Integer raceID) {
        
        // if the results list is null, then let's create one,
        // fetch fetch existing datapoints from the DB,
        // and add them to the resultsList;
        
        if (raceResultsMap == null) {
            raceResultsMap = new ConcurrentHashMap();
            
            if(!raceResultsMap.containsKey(raceID)) raceResultsMap.put(raceID, FXCollections.observableArrayList(Result.extractor()));

            Task processNewResult = new Task<Void>() {

                @Override 
                public Void call() {
                   logger.debug("ResultsDAO: Runing the getResults querry");
                   final List<Result> results = HibernateUtil.loadReadOnly("from Result");
                    
                    // There should be one result for a bib in a race
                    final List<Result> duplicates = new ArrayList<>();
                    
                    // Group by race so that each race's list gets a single addAll
                    final Map<Integer,List<Result>> loadedByRace = new HashMap<>();
                    results.stream().forEach(r -> {
                        //resultsMap.put(r.getBib() + " " + r.getRaceID(), r);
                        
                        //We can do this outside of the UI thread since the UI 
                        // does not know about it yet... 
                        r.recalcTimeProperties();
                        
                        if (!resultsMap.containsKey(r.getBib())) resultsMap.put(r.getBib(), new ConcurrentHashMap<>());
                        if (resultsMap.get(r.getBib()).putIfAbsent(r.getRaceID(),r) != null) {
                            duplicates.add(r);
                            return;
                        }
                        
                        if(!raceResultsMap.containsKey(r.getRaceID())) raceResultsMap.put(r.getRaceID(), FXCollections.observableArrayList(Result.extractor()));
                        
                        if(!r.isEmpty()) loadedByRace.computeIfAbsent(r.getRaceID(), k -> new ArrayList<>()).add(r);
                    });
                    
                    final CountDownLatch doneLatch = new CountDownLatch(1);
                    Platform.runLater(() -> {
                        loadedByRace.forEach((raceId, list) -> {
                            raceResultsMembers.computeIfAbsent(raceId, k -> new HashSet<>()).addAll(list);
                            raceResultsMap.get(raceId).addAll(list);
                            LiveScores.request(raceId);
                        });
                        doneLatch.countDown();
                    });
                    logger.debug("Waiting for raceResultsMap to get updated...");
                    try {
                        doneLatch.await();
                        logger.debug("Done waiting for raceResultsMap!");
                    } catch (InterruptedException e) {
                        // ignore exception
                    }
                    resultsLoaded.countDown();
                    
                    if (!duplicates.isEmpty()) {
                        logger.warn("Removing {} duplicate results", duplicates.size());
                        HibernateUtil.saveBatch(duplicates, (s, r) -> s.delete(r), r -> false, r -> {});
                        // We don't know if we kept the right one
                        duplicates.forEach(r -> resultsQueue.add(r.getBib()));
                    }
                    
                    try {
                        reprocessAllCRs();
                    } catch (Exception e) {
                        logger.error("Unable to check the course records", e);
                    }

                    logger.debug("ResultsDAO: new result processing thread started");
                    while(true) {
                        Set<String> pendingBibs = new HashSet();
                        try {
                            
                            logger.debug("ResultsDAO ProcessNewResult Thread: Waiting for more bibs to process...");
                            pendingBibs.add(resultsQueue.take());
                            logger.debug("ResultsDAO ProcessNewResult Thread: The wait is over...");
                            
                            // Times rarely come in 1 at a time. For live timing we wait 
                            // 100ms and go. If a bulk change is still streaming in 
                            // (import, reprocess, etc) keep collecting so that each 
                            // bib is recalculated once and not once per partial batch. 
                            long settleDeadline = System.currentTimeMillis() + MAX_SETTLE_MILLIS;
                            int drained;
                            do {
                                Thread.sleep(100); 
                                drained = resultsQueue.drainTo(pendingBibs);
                            } while ((timingDAO.isBusy() || (drained > 0 && pendingBibs.size() > FxBulk.UPDATE_THRESHOLD)) 
                                    && System.currentTimeMillis() < settleDeadline);
                            
                            final boolean recalculated = pendingBibs.remove(RECALCULATED);
                            logger.debug("ResultsDAO ProcessNewResult Thread: Processing: " + pendingBibs.size());
                            
                            final boolean bulk = pendingBibs.size() > FxBulk.UPDATE_THRESHOLD;
                            if (bulk) beginBusy();

                            final List<ProcessedBib> processed = new ArrayList();
                            try {
                                pendingBibs.stream().forEach(pb -> {
                                    try {
                                        // What did we have before we started?
                                        Map<Integer,Result.TimeSnapshot> before = new HashMap();
                                        Map<Integer,Result> existing = resultsMap.get(pb);
                                        if (existing != null) existing.forEach((raceID, r) -> before.put(raceID, r.snapshot()));

                                        processBib(pb);

                                        resultsMap.get(pb).forEach((raceID, r) -> {
                                            Result.TimeSnapshot after = r.snapshot();
                                            Result.TimeSnapshot was = before.get(raceID);
                                            boolean changed = (was == null) ? !after.isEmpty() : !was.equals(after);
                                            // Not yet in the DB but should be
                                            if (r.getID() == null && !after.isEmpty()) changed = true;
                                            // In the DB but should not be
                                            if (r.getID() != null && after.isEmpty()) changed = true;
                                            processed.add(new ProcessedBib(r, after, changed));
                                        });
                                    } catch (Exception e) {
                                        logger.error("ResultsDAO ProcessNewResult Thread: Unable to process bib {}", pb, e);
                                    }
                                });

                                // Only touch the database for the results that actually changed.
                                List<Result> changedResults = processed.stream().filter(pb -> pb.changed()).map(pb -> pb.result()).collect(Collectors.toList());
                                logger.debug("ResultsDAO ProcessNewResult Thread: " + changedResults.size() + " of " + processed.size() + " results changed");
                                saveResults(changedResults);
                                if (recalculated && unsavedResults.isEmpty()) whenRecalculated.run();

                                processed.stream().forEach(pb -> {
                                    Integer raceID = pb.result().getRaceID();
                                    if(!raceResultsMap.containsKey(raceID)) raceResultsMap.put(raceID, FXCollections.observableArrayList(Result.extractor()));
                                });
                            } finally {
                                // Every result we looked at gets refreshed in the UI, even 
                                // if the times are the same, since a status change
                                // (DNF, DQ, etc) also lands here and the counters need to see it. 
                                Platform.runLater(() -> {
                                    try {
                                        publishResults(processed);
                                    } finally {
                                        if (bulk) endBusy();
                                    }
                                });
                            }
                            
                            processed.stream().filter(pb -> pb.changed()).map(pb -> pb.result()).forEach(r -> {
                                if (!r.isEmpty() && r.getFinish()>0) {
                                    String raceName = "";
                                    Race race = RaceDAO.getInstance().getRaceByID(r.getRaceID());
                                    if (race == null || participantDAO.getParticipantByBib(r.getBib()) == null) return;
                                    
                                    if (RaceDAO.getInstance().listRaces().size() > 1) raceName = race.getRaceName();
                                        
                                    String bib = r.getBib();
                                    //String time = DurationFormatter.durationToString(r.getFinishDuration().minus(r.getStartDuration()), "[HH:]MM:SS");
                                    ProcessedResult pr = processResult(r,race);
                                    String time = DurationFormatter.durationToString(pr.getChipFinish(), "[HH:]MM:SS");
                                    
                                    JSONObject json = new JSONObject();
                                    json.put("Bib", bib);
                                    json.put("Race", raceName);
                                    json.put("Time", time);
                                    HTTPServices.getInstance().publishEvent("RESULT", json);
                                }
                            });
                            // If it is full then so be it. The times are what matters.
                            processed.forEach(pb -> checkForCRQueue.offer(pb.result()));
                            
                            Thread.sleep(100); 
                        } catch (InterruptedException ex) {
                            logger.debug("Interrupted",ex);
                        } catch (Exception ex) {
                            // Don't let one bad batch kill the processing thread
                            logger.error("ResultsDAO ProcessNewResult Thread: Unexpected exception", ex);
                        }
                        
                        
                    }

                }
            };
            Thread processNewResultThread = new Thread(processNewResult);
            processNewResultThread.setName("Thread-ProcessNewResultThread");
            processNewResultThread.setDaemon(true);
            processNewResultThread.setPriority(1);
            processNewResultThread.start();
            
            Task lookForCRs = new Task<Void>() {

                @Override 
                public Void call() {
                    Integer sleepTime = 15000; // 15 seconds
                    logger.debug("ResultsDAO: new CR checking thread started");
                    while(true) {
                        try {
                            for(Race race: RaceDAO.getInstance().listRaces()){
                                if (race.getCourseRecords().size()>0) sleepTime = 1000; // reset the sleep time
                            }
                            
                            List<Result> newResults = new ArrayList();
                            newResults.add(checkForCRQueue.take());
                            logger.debug("ResultsDAO LookforCRs Thread: Waiting for more results to process...");
                            
                            logger.debug("ResultsDAO LookforCRs Thread: The wait is over...");
                            Thread.sleep(100); // results rarely come in 1 at a time
                            checkForCRQueue.drainTo(newResults);

                            newResults.forEach(r -> {
                                // The race may have been deleted by now
                                Race race = RaceDAO.getInstance().getRaceByID(r.getRaceID());
                                if (race == null) return;
                                race.getCourseRecords().forEach(cr -> {
                                    try {
                                        Result existing = cr.newRecord().get();
                                        cr.checkRecord(r);
                                        Result newRes = cr.newRecord().getValue();
                                        if (existing != null && (newRes == null || !existing.getBib().equals(newRes.getBib()))) {
                                            existing.getCourseRecords().remove(cr);
                                        }
                                    } catch (Exception e) {
                                        logger.error("ResultsDAO LookforCRs Thread: Unable to check bib {}", r.getBib(), e);
                                    }
                                });
                            });
                            
                            Thread.sleep(sleepTime); 
                        } catch (InterruptedException ex) {
                            logger.debug("Interrupted",ex);
                        } catch (Exception ex) {
                            logger.error("ResultsDAO LookforCRs Thread: Unexpected exception", ex);
                        }
                        
                        
                    }

                }
            };
            Thread lookForCRsThread = new Thread(lookForCRs);
            lookForCRsThread.setName("Thread-LookforCRsThread");
            lookForCRsThread.setDaemon(true);
            lookForCRsThread.setPriority(1);
            lookForCRsThread.start();
     
        }
    
        
        if(!raceResultsMap.containsKey(raceID)) raceResultsMap.put(raceID, FXCollections.observableArrayList(Result.extractor()));

        logger.trace("ResultsDAO.getResults for race ID " + raceID + " returning " + raceResultsMap.get(raceID).size());
        return raceResultsMap.get(raceID);
        
        
    }
    
    
    /**
     * Save the results that changed and delete the ones that no longer have any 
     * times. Only the results thread calls this. 
     */
    private void saveResults(List<Result> changed) {
        // The ones that did not work the last time get another chance
        List<Result> batch = new ArrayList<>(changed);
        unsavedResults.stream().filter(r -> !changed.contains(r)).forEach(batch::add);
        // Never made it into the database, so there is nothing to delete
        batch.removeIf(r -> r.isEmpty() && r.getID() == null);
        
        unsavedResults = HibernateUtil.saveBatch(batch, 
                (s, r) -> {
                    if (r.isEmpty()) s.delete(r);
                    else s.saveOrUpdate(r);
                }, 
                r -> r.getID() == null, 
                r -> {
                    r.setID(null);
                    r.setSplitMap(new HashMap<>(r.getSplitMap()));
                });
        if (!unsavedResults.isEmpty()) logger.error("{} results are not saved yet", unsavedResults.size());
        
        // The deleted ones start over with a new Result
        batch.stream().filter(r -> r.isEmpty() && !unsavedResults.contains(r))
                .forEach(r -> resultsMap.get(r.getBib()).remove(r.getRaceID(), r));
    }
    
    /**
     * Push a batch of recalculated results into the per-race ObservableLists. 
     * Must run on the JavaFX thread. 
     * 
     * A few results are updated in place, which keeps the table selection. A 
     * big batch quietly updates the properties and then replaces the list 
     * content in one shot so that the tables sort once and not once per result.
     */
    private void publishResults(List<ProcessedBib> processed){
        Map<Integer,List<ProcessedBib>> byRace = new HashMap();
        processed.forEach(pb -> byRace.computeIfAbsent(pb.result().getRaceID(), k -> new ArrayList()).add(pb));
        
        byRace.forEach((raceID, batch) -> {
            ObservableList<Result> list = raceResultsMap.get(raceID);
            Set<Result> members = raceResultsMembers.computeIfAbsent(raceID, k -> new HashSet<>());
            
            if (batch.size() <= FxBulk.UPDATE_THRESHOLD) {
                batch.forEach(pb -> {
                    Result r = pb.result();
                    if (!pb.times().isEmpty()) {
                        r.applyTimeProperties(pb.times(), true);
                        if (members.add(r)) {
                            list.add(r);
                            logger.trace("ResultsDAO new/updated result added " + r.getBib() + " from race " + raceID + " new total " + list.size() );
                        }
                    } else if (members.remove(r)) {
                        list.remove(r);
                    }
                });
            } else {
                Set<Result> removed = new HashSet();
                List<Result> added = new ArrayList();
                batch.forEach(pb -> {
                    Result r = pb.result();
                    if (!pb.times().isEmpty()) {
                        r.applyTimeProperties(pb.times(), false);
                        if (members.add(r)) added.add(r);
                    } else if (members.remove(r)) {
                        removed.add(r);
                    }
                });
                logger.debug("ResultsDAO bulk publish for race " + raceID + ": " + batch.size() + " results, " + added.size() + " new, " + removed.size() + " removed");
                FxBulk.replace(list, removed::contains, added);
            }
            LiveScores.request(raceID);
        });
    }
    
    /**
     * A stable copy of a race's results for code that runs off of the JavaFX 
     * thread. The ObservableList itself is only safe to walk on the JavaFX thread.
     */
    public List<Result> copyResults(Integer raceID){
        ObservableList<Result> list = getResults(raceID);
        if (Platform.isFxApplicationThread()) return new ArrayList(list);
        
        FutureTask<List<Result>> copy = new FutureTask<>(() -> new ArrayList<Result>(list));
        Platform.runLater(copy);
        try {
            return copy.get(30, TimeUnit.SECONDS);
        } catch (Exception ex) {
            logger.warn("ResultsDAO::copyResults: Unable to get a copy of the results for race " + raceID, ex);
            return new ArrayList();
        }
    }
    
    public void reprocessAllCRs(){
        raceDAO.listRaces().forEach(r -> reprocessAllCRs(r));
    }
    public void reprocessAllCRs(Race race){
        // Loop through all results for a race and match them up 
        // with the CR's.
        
        // Main goal is to make sure a result that was revised or removed 
        // is no longer listed as the new CR
        
        // This will do CRs x Results comparisions. 
        // No easy way to short circut this since we can't easily sort by segment
        // without looping throgh everything anyway or getting really complex
        // with pre-computing things to save half a second of time. 
        
        List<Result> results = copyResults(race.getID());
        List<CourseRecord> crs = race.getCourseRecords();
        
        crs.forEach(cr -> {
            logger.debug("ResultsDAO::reprocessAllCRs: SegmentID=" + cr.getSegmentID() + " " + cr.getSex() + " " + cr.getCategory());
            //Result existing = cr.newRecord().get();
            
            cr.clearNewRecord();
            
            results.forEach(r -> {
                cr.checkRecord(r);
            });
            Result newRes = cr.newRecord().getValue();
//            if (existing != null && (newRes == null || !existing.getBib().equals(newRes.getBib()))) {
//                existing.getCourseRecords().remove(cr);
//            }
        });
        
    }
    
    public void reprocessAllResults(){
        resultsQueue.addAll(resultsMap.keySet());
    }    
    
    /** 
     * Recalculate everybody that is in a race, and those that have a result from 
     * when they were. Call this from the JavaFX thread. 
     */
    public void reprocessRaceResults(Race r) {
        Set<Integer> waves = r.getWaves().stream().map(Wave::getID).collect(Collectors.toSet());
        Set<String> bibs = bibsWithResults(r);
        participantDAO.listParticipants().stream()
                .filter(p -> p.getWaveIDs().stream().anyMatch(waves::contains))
                .forEach(p -> bibs.add(p.getBib()));
        resultsQueue.addAll(bibs);
    }
    
    /** Does the event file have any results in it? */
    public boolean hasStoredResults() {
        return HibernateUtil.fromTransaction(s -> s.createQuery("select count(*) from Result", Long.class).uniqueResult()) > 0;
    }
    
    /** Every bib with a stored result for this race */
    public Set<String> bibsWithResults(Race r) {
        Set<String> bibs = new HashSet<>();
        resultsMap.forEach((bib, results) -> {
            if (results.containsKey(r.getID())) bibs.add(bib);
        });
        return bibs;
    }
    
    /** 
     * Start over with every result we have or could have. Waits for the data to 
     * be loaded first, so it does its work in the background. 
     * 
     * @param whenSaved called once all of the new results are in the database
     */
    public void recalculateAll(Runnable whenSaved) {
        beginBusy();
        whenRecalculated = whenSaved;
        List<String> participants = participantDAO.listParticipants().stream().map(Participant::getBib).toList();
        Thread t = new Thread(() -> {
            try {
                raceDAO.listRaces().stream().findFirst().ifPresent(r -> getResults(r.getID())); // starts the results thread
                resultsLoaded.await();
                Set<String> bibs = new HashSet<>(participants);
                bibs.addAll(resultsMap.keySet());
                bibs.addAll(timingDAO.getAllBibs());
                bibs.remove("");
                logger.info("Recalculating the results for {} bibs", bibs.size());
                resultsQueue.addAll(bibs);
                resultsQueue.add(RECALCULATED);
            } catch (InterruptedException ex) {
                logger.warn("Interrupted", ex);
            } finally {
                endBusy();
            }
        }, "Thread-recalculateAll");
        t.setDaemon(true);
        t.start();
    }
    
    // Look up everything we know about a bib and hand it to the ResultCalculator
    private void processBib(String bib){
        logger.trace("ResultsDAO.processBib: " + bib);
        
        Map<Integer,Result> results = resultsMap.computeIfAbsent(bib, k -> new ConcurrentHashMap<>());
        results.values().forEach(Result::clearTimes);
        
        Participant p = participantDAO.getParticipantByBib(bib);
        if (p == null) return;
        logger.trace("Processing " + p.fullNameProperty().getValueSafe());
        
        if (p.getStatus().equals(Status.DNS)) return; // They did not start
        if (timingDAO.getCookedTimesByBib(bib).isEmpty() && timingDAO.getOverridesByBib(bib).isEmpty()) return;
        
        p.getWaveIDs().forEach(i -> {
            Wave wave = raceDAO.getWaveByID(i);
            if (wave == null) return;
            Race race = wave.getRace();
            
            Result r = results.computeIfAbsent(race.getID(), k -> {
                Result added = new Result();
                added.setBib(bib);
                added.setRaceID(k);
                return added;
            });
            
            ResultCalculator.Times t = ResultCalculator.calculate(calculatorInput(bib, race, wave));
            
            // Nothing but stray reads? Then there is no result. 
            r.clearTimes();
            if (!t.isSeen()) return;
            
            r.setStartDuration(t.getStartDuration());
            r.setWaveStartDuration(t.getWaveStartDuration());
            t.getSplitMap().forEach(r::setSplitTime);
            r.setFinishDuration(t.getFinishDuration());
            
            logger.debug("ResultsDAO.processBib: Final Result: " + r.getBib() + " " + r.getStartDuration() + " -> " + r.getFinishDuration());
        });
        
    }
    
    /** 
     * How long before the start of their assigned wave they went off, as a 
     * negative duration. Null if they did not. 
     */
    private static Duration earlyStart(Participant p, Race race) {
        for (Wave w: race.getWaves()) {
            if (p.getWaveIDs().contains(w.getID())) return ResultCalculator.earlyStart(calculatorInput(p.getBib(), race, w)).orElse(null);
        }
        return null;
    }
    
    private static ResultCalculator.Input calculatorInput(String bib, Race race, Wave wave) {
        // get a list of times and backup times
        List<ResultCalculator.Read> reads = new ArrayList<>();
        List<ResultCalculator.Read> backupReads = new ArrayList<>();
        timingDAO.getCookedTimesByBib(bib).forEach(c -> {
            (c.getBackupTime() ? backupReads : reads).add(new ResultCalculator.Read(c.getTimestamp(), c.getTimingLocationId()));
        });
        reads.sort(Comparator.comparing(ResultCalculator.Read::time));
        backupReads.sort(Comparator.comparing(ResultCalculator.Read::time));
        logger.trace("ResultsDAO.calculatorInput: {} has {} times and {} backup times", bib, reads.size(), backupReads.size());
        
        Map<Integer,Duration> overrides = new HashMap<>();
        overridesFor(bib).stream().filter(o -> TimeOverrideType.OVERRIDE.equals(o.getOverrideType()))
                .forEach(o -> overrides.put(o.getSplitId(), o.getRelative() ? o.getTimestamp().negated() : o.getTimestamp()));
        
        Duration maxStart = race.raceMaxStartDuration();
        if (maxStart == null || maxStart.isZero()) maxStart = wave.waveMaxStartProperty();
        
        return new ResultCalculator.Input(
                bib, 
                waveStartOffset(wave),
                race.getWaves().stream().map(w -> waveStartOffset(w)).toList(),
                maxStart,
                race.getSplits().stream().map(sp -> new ResultCalculator.SplitPoint(
                        sp.getID(), sp.getPosition(), sp.getTimingLocationID(), sp.splitMinTimeDuration())).toList(),
                reads, 
                backupReads, 
                overrides);
    }
    
    private static Duration waveStartOffset(Wave w) {
        return Duration.between(LocalTime.MIDNIGHT, w.waveStartProperty());
    }
    
    public void saveRaceReport(RaceReport rr){
        HibernateUtil.inTransaction(s -> s.saveOrUpdate(rr));
    }
            
    public void removeRaceReport(RaceReport rr){
        HibernateUtil.inTransaction(s -> s.delete(rr));
    }
    
    public void saveReportDestination(ReportDestination p) {
        HibernateUtil.inTransaction(s -> s.saveOrUpdate(p));
        //Platform.runLater(() -> {
        if (!reportDestinationList.contains(p)) reportDestinationList.add(p);
        //});
        
    }
    
    public void refreshReportDestinationList() { 
        List<ReportDestination> list = new ArrayList<>();
        
        reportDestinationListInitialized.setValue(TRUE);

        logger.debug("Runing the refreshReportDestinationList Query");

        try {  
            list = HibernateUtil.fromTransaction(s -> s.createQuery("from ReportDestination", ReportDestination.class).list());
        } catch (Exception e) {
            logger.error("Unable to load the report destinations", e);
        } 

        logger.debug("Returning the refreshReportDestinationList list: " + list.size());
        reportDestinationList.addAll(list);   

    }     
    
    public ObservableList<ReportDestination> listReportDestinations() { 

        if (!reportDestinationListInitialized.get()) refreshReportDestinationList();
        return reportDestinationList;
        //return list;
    }     
    
    public ReportDestination getReportDestinationByUUID(String id) {
        logger.trace("Looking for a timingLocation with id " + id);
        // This is ugly. Setup a map for faster lookups
        if (!reportDestinationListInitialized.get()) refreshReportDestinationList();
        Optional<ReportDestination> result = reportDestinationList.stream()
                    .filter(t -> Objects.equals(t.getUUID(), id))
                    .findFirst();
        if (result.isPresent()) {
            logger.trace("Found " + result.get().getName());
            return result.get();
        } 
        
        return null;
    }
    
    public ReportDestination getReportDestinationByID(Integer id) {
        logger.trace("Looking for a timingLocation with id " + id);
        // This is ugly. Setup a map for faster lookups
        if (!reportDestinationListInitialized.get()) refreshReportDestinationList();
        Optional<ReportDestination> result = reportDestinationList.stream()
                    .filter(t -> Objects.equals(t.getID(), id))
                    .findFirst();
        if (result.isPresent()) {
            logger.trace("Found " + result.get().getName());
            return result.get();
        } 
        
        return null;
    }

    public void removeReportDestination(ReportDestination op) {
        
        HibernateUtil.inTransaction(s -> s.delete(op));
        reportDestinationList.remove(op);
        op.shutdownTransport();
    }
    
    
    
    public void saveRaceReportOutputTarget(RaceOutputTarget t) {
        HibernateUtil.inTransaction(s -> s.saveOrUpdate(t));
    }

    public void removeRaceReportOutputTarget(RaceOutputTarget t) {
        HibernateUtil.inTransaction(s -> s.delete(t));
    }
    
    
    
    public void processAllReports(){
        raceDAO.listRaces().forEach(r -> {processReports(r, null);});
    }
    
    public void processReport(RaceReport rr) {
        processReports(rr.getRace(),rr);
    }
    
    /**
     * Turn the raw times into the official ones: chip and gun time, splits, 
     * segments, cutoffs, penalties and bonuses. There must be a participant for the bib.
     */
    public ProcessedResult processResult(Result res, Race race){
        Participant p = participantDAO.getParticipantByBib(res.getBib());
        ProcessedResult pr = ResultScorer.score(res, race, p, overridesFor(res.getBib()));
        pr.earlyStart = earlyStart(p, race);
        return pr;
    }
    
    /**
     * The official results of a race, in order and with their places. 
     * Bibs that nobody is wearing are left out. 
     */
    public List<ProcessedResult> scoreRace(Race race){
        List<ProcessedResult> results = new ArrayList<>();
        copyResults(race.getID()).forEach(res -> {
            // TODO: Maybe add an option to create a participant on the fly, but
            // this could gete messy with all of the random RFID chips out there.
            // Either way, this would be handled on the timing tab, not here.
            if (participantDAO.getParticipantByBib(res.getBib()) == null) return;
            results.add(processResult(res, race));
        });
        ResultScorer.rank(results, race);
        return results;
    }
    
    private static List<TimeOverride> overridesFor(String bib) {
        return timingDAO.getOverridesByBib(bib).map(o -> List.copyOf(o)).orElse(List.of());
    }
    
    /**
     * Run one report of a race, or all of the enabled ones if there is no report given. 
     * 
     * Every race has its own thread, so that two runs can't write to the same 
     * file at the same time. Whatever is asked for while one is running is 
     * done together in the next one. 
     */
    public void processReports(Race r, RaceReport rr){
        synchronized (pendingReports) {
            PendingReports waiting = pendingReports.get(r.getID());
            if (waiting != null) {
                waiting.add(rr);
                return;
            }
            PendingReports next = new PendingReports();
            next.add(rr);
            pendingReports.put(r.getID(), next);
            reportExecutors.computeIfAbsent(r.getID(), k -> newReportExecutor(r)).execute(() -> runReports(r));
        }
    }
    
    private static class PendingReports {
        private boolean allEnabled = false;
        private final Set<RaceReport> reports = Collections.newSetFromMap(new IdentityHashMap<>());
        
        void add(RaceReport rr) {
            if (rr == null) allEnabled = true;
            else reports.add(rr);
        }
    }
    
    private void runReports(Race r) {
        PendingReports wanted;
        synchronized (pendingReports) {
            wanted = pendingReports.remove(r.getID());
        }
        try {
            List<ProcessedResult> results = scoreRace(r);
            // for each report, feed it the results list
            if (wanted.allEnabled) {
                List.copyOf(r.raceReportsProperty()).stream().filter(rr -> !wanted.reports.contains(rr)).forEach(rr -> {
                    runReport(r, () -> rr.processResultIfEnabled(results));
                });
            }
            wanted.reports.forEach(rr -> runReport(r, () -> rr.processResultNow(results)));
        } catch (Exception ex) {
            logger.error("Unable to run the reports for {}", r.getRaceName(), ex);
        }
    }
    
    private static void runReport(Race r, Runnable report) {
        try {
            report.run();
        } catch (Exception ex) {
            // The others may still work
            logger.error("Unable to run a report for {}", r.getRaceName(), ex);
        }
    }
    
    private static ExecutorService newReportExecutor(Race r) {
        ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 30, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), task -> {
            Thread t = new Thread(task, "Thread-processRaceReports-" + r.getRaceName());
            t.setDaemon(true);
            t.setPriority(1);
            return t;
        });
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }
}
