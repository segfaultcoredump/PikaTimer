/* 
 * Copyright (C) 2024 John Garner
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

import org.pikatimer.race.RaceDAO;
import org.pikatimer.race.Wave;
import org.pikatimer.race.WaveAssignment;
import org.pikatimer.results.ResultsDAO;
import org.pikatimer.util.AlphanumericComparator;
import org.pikatimer.util.HTTPServices;
import java.time.LocalDate;
import java.util.List; 
import org.pikatimer.util.HibernateUtil;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import javafx.application.Platform;
import javafx.beans.property.BooleanProperty;
import javafx.beans.property.SimpleBooleanProperty;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.concurrent.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * TODO: Figure out the locking so that mass updates/deletes/etc do not screw things up
 */

/**
 *
 * @author jcgarner
 */
public class ParticipantDAO {
    private static final Logger logger = LoggerFactory.getLogger(ParticipantDAO.class);
    
    private static final ObservableList<Participant> participantsList = FXCollections.observableArrayList(Participant.extractor());
    private static final Map<String,Participant> Bib2ParticipantMap = new HashMap<>();
    private static final Map<Integer,Participant> ID2ParticipantMap = new HashMap<>(); 
    private static final Map<Participant,String> Participant2BibMap = new HashMap<>();
    private static final ResultsDAO resultsDAO = ResultsDAO.getInstance();
    private static final BooleanProperty participantsListInitialized = new SimpleBooleanProperty(false);
    //Semaphore semaphore = new Semaphore(1);
    
    private static final CountDownLatch participantsLoadedLatch = new CountDownLatch(1);
    
    private static final ObservableList<CustomAttribute> customAttributeList = FXCollections.observableArrayList(CustomAttribute.extractor());
    
    /**
    * SingletonHolder is loaded on the first execution of Singleton.getInstance() 
    * or the first access to SingletonHolder.INSTANCE, not before.
    */
    private static class SingletonHolder { 
            private static final ParticipantDAO INSTANCE = new ParticipantDAO();
    }

    public static ParticipantDAO getInstance() { 
        synchronized(participantsListInitialized){
              if (!participantsListInitialized.getValue()) {
                  participantsListInitialized.set(true);
                  refreshParticipantsList();
              }
        }
        return SingletonHolder.INSTANCE; 
    }
    
    public void addParticipant(Participant p) {
        List part = new ArrayList();
        part.add(p);
        addParticipant(part);
        
//        Session s=HibernateUtil.getSessionFactory().getCurrentSession();
//        s.beginTransaction();
//        s.save(p);
//        s.getTransaction().commit();
//        Platform.runLater(() -> {
//            participantsList.add(p);
//        });
//        Participant2BibMap.put(p, p.getBib()); 
//        Bib2ParticipantMap.put(p.getBib(),p); 
//        ID2ParticipantMap.put(p.getID(),p);
//        resultsDAO.getResultsQueue().add(p.getBib()); 
//        
//        if (p.bibProperty().isEmpty().not().get()) HTTPServices.getInstance().publishEvent("PARTICIPANT", p.getJSONObject());
        
    }
    
    public void addParticipant(List<Participant> newParticipantList) {
        // save() always hands out a new ID, so there is nothing to reset
        List<Participant> failed = HibernateUtil.saveBatch(newParticipantList, (s, p) -> s.save(p), p -> true, p -> {});
        if (!failed.isEmpty() && failed.size() == newParticipantList.size()) 
            throw new IllegalStateException("Unable to save " + failed.size() + " participants");
        
        List<Participant> added = new ArrayList<>(newParticipantList);
        added.removeAll(failed);
        for (Participant p: added) {
            Participant2BibMap.put(p, p.getBib()); 
            Bib2ParticipantMap.put(p.getBib(),p); 
            ID2ParticipantMap.put(p.getID(),p);
            resultsDAO.getResultsQueue().add(p.getBib()); 
            
            if (p.bibProperty().isEmpty().not().get()) HTTPServices.getInstance().publishEvent("PARTICIPANT", p.getJSONObject());

        }

        Platform.runLater(() -> {
            //refreshParticipantsList();
            participantsList.addAll(added); 
        });
        
        
        
    }
    private static void refreshParticipantsList() { 

        Task fetchParticipants = new Task<Void>() {
                
            @Override 
            public Void call() {
                logger.debug("ParticipantDAO:: refreshParticipantsList Runing the Query");

                try {  
                    final List<Participant> list = HibernateUtil.loadReadOnly("from Participant");
                    final List<CustomAttribute> attributeList = HibernateUtil.loadReadOnly("from CustomAttribute");

                    logger.debug("ParticipantDAO::refreshParticipantsList found " + list.size() + " Participants");
                    //if(!participantsList.isEmpty()) participantsList.clear();

                    Platform.runLater(() -> {
                            participantsList.setAll(list);
                            customAttributeList.setAll(attributeList);
                    });
                    
                    
                    list.forEach(p -> {
                        Participant2BibMap.put(p, p.getBib()); 
                        Bib2ParticipantMap.put(p.getBib(),p); 
                        ID2ParticipantMap.put(p.getID(),p);
                    });
                } catch (Exception e) {
                    logger.debug(e.getMessage());
                } 
                participantsLoadedLatch.countDown();
                return null;
            }
        }; 

        new Thread(fetchParticipants).start();
            
    }     
    
    public ObservableList<Participant> listParticipants() { 

        //if (participantsList.isEmpty() ) refreshParticipantsList();
        
        return participantsList;
        //return list;
    }      

    public void removeParticipant(Participant p) {
        List<Participant> participantList = new ArrayList();
        participantList.add(p);
        removeParticipants(participantList);
//        
//        participantsList.remove(p);
//        Participant2BibMap.remove(p);
//        Bib2ParticipantMap.remove(p.getBib()); 
//        ID2ParticipantMap.remove(p.getID());
//        
//        Session s=HibernateUtil.getSessionFactory().getCurrentSession();
//        s.beginTransaction();
//        s.delete(p);
//        s.getTransaction().commit(); 
//        
//        resultsDAO.getResultsQueue().add(p.getBib()); 
    }      
    
    public void clearAll() {
        removeParticipants(participantsList);
    }
    public void removeParticipants(List<Participant> rl) {
        

        Task task;
        task = new Task<Void>() {
            @Override public Void call() {
                blockingRemoveParticipants(rl);
//                List<Participant> removeList = new ArrayList(rl);              
//
//                Session s=HibernateUtil.getSessionFactory().getCurrentSession();
//                s.beginTransaction();
//                int count = 0;
//                for (Participant p : removeList) {
//                    Participant2BibMap.remove(p);
//                    Bib2ParticipantMap.remove(p.getBib());
//                    ID2ParticipantMap.remove(p.getID());
//                    resultsDAO.getResultsQueue().add(p.getBib());
//                    s.delete(p); 
//                    
//                    if ( ++count % 20 == 0 ) {
//                        //flush a batch of updates and release memory:
//                        s.flush();
//                        s.clear();
//                    }
//                    
//                }
//                s.getTransaction().commit(); 
//                
//                Platform.runLater(() -> {
//                        //refreshParticipantsList();
//                        participantsList.removeAll(removeList);
//                    });
//                
                return null;
            }
        };
        new Thread(task).start();
    }   
    public void blockingClearAll() {
        blockingRemoveParticipants(participantsList);
    }
    public void blockingRemoveParticipants(List<Participant> rl) {
        logger.debug("Removing {} participants from participantsList...", rl.size());
        // clone the list
        List<Participant> removeList = new ArrayList(rl);
              
        HibernateUtil.inTransaction(s -> HibernateUtil.forEach(s, removeList, s::delete));
        for (Participant p : removeList) {
            Participant2BibMap.remove(p);
            Bib2ParticipantMap.remove(p.getBib(), p);
            ID2ParticipantMap.remove(p.getID());
            resultsDAO.getResultsQueue().add(p.getBib());
        }
        logger.debug("Done with database commit");
        
        if (Platform.isFxApplicationThread()) {
            participantsList.removeAll(removeList);
        } else {
            CountDownLatch runLaterLatch = new CountDownLatch(1);
            logger.debug("runLaterLatch is now at {}",runLaterLatch.getCount());
            Platform.runLater(() -> {
                    logger.debug("Removing participants from participantsList...");
                    participantsList.removeAll(removeList);
                    logger.debug("Done!");
                    runLaterLatch.countDown();
                    logger.debug("runLaterLatch is now at {}",runLaterLatch.getCount());
            });

            try {
                runLaterLatch.await();
                logger.debug("runLaterLatch is now at {}",runLaterLatch.getCount());
            } catch (InterruptedException ex) {
                //meh
            }
        }
    }  
    
    /** The event was moved. Call this from the JavaFX thread. */
    public void updateAges(LocalDate eventDate) {
        List<Participant> changed = listParticipants().stream().filter(p -> p.updateAge(eventDate)).toList();
        logger.info("{} participants have a different age on {}", changed.size(), eventDate);
        if (changed.isEmpty()) return;
        // This also recalculates their results 
        new Thread(() -> updateParticipant(changed), "Thread-updateAges").start();
    }
    
    public void updateParticipant(Participant p){
        List<Participant> list = new ArrayList();
        list.add(p);
        updateParticipant(list);
    }
    public synchronized void updateParticipant(List<Participant> pList) {
        if (pList == null){
            logger.debug("ParticipantDAO::updateparticipant: pList is NULL!");
            return;
        }
        
        //Thread.ofVirtual().start(() -> {
            RuntimeException failure = null;
            for(Participant p:pList) {
                try {
                    HibernateUtil.inTransaction(s -> s.update(p));
                } catch (RuntimeException e) {
                    // The others still deserve to be saved
                    logger.error("Unable to save participant {}", p.getBib(), e);
                    failure = e;
                    continue;
                }
                if ( ! p.getBib().equals(Participant2BibMap.get(p))) {
                    // bib number changed
                    logger.debug("bib Number Change... "); 
                    String oldBib = Participant2BibMap.get(p);
                    // When two of them swap bibs then somebody else already has the old one
                    Bib2ParticipantMap.remove(oldBib, p);
                    Bib2ParticipantMap.put(p.getBib(), p);

                    Participant2BibMap.replace(p,p.getBib()); 

                    // Flush out any old results
                    resultsDAO.getResultsQueue().add(oldBib);
                }
                resultsDAO.getResultsQueue().add(p.getBib()); 

                if (p.bibProperty().isEmpty().not().get()) HTTPServices.getInstance().publishEvent("PARTICIPANT", p.getJSONObject());
            }
            
            if (failure != null) throw failure;
            
            // Push to RSU
            //RunSignUpDAO rsuDAO = RunSignUpDAO.getInstance();

//            if (rsuDAO.isSetup().get() ) {
//                Thread.ofVirtual().start(() -> {
//                    rsuDAO.syncToRSU();
//                });
//            }
        //});
     } 
    
    public Participant getParticipantByBib(String b) {
        if (b == null || b.isEmpty()) return null;
        try {
            participantsLoadedLatch.await();
        } catch (InterruptedException ex) {
            logger.debug("Interrupted!", ex);
        }
        return Bib2ParticipantMap.get(b);
    }
    public Participant getParticipantByID(Integer id) {
        try {
            participantsLoadedLatch.await();
        } catch (InterruptedException ex) {
            logger.debug("Interrupted!", ex);
        }
        return ID2ParticipantMap.get(id); 
    }
    
    public ObservableList<CustomAttribute> getCustomAttributes() {
        return customAttributeList;
    }
    
    public void saveCustomAttribute(CustomAttribute cr){
        HibernateUtil.inTransaction(s -> s.saveOrUpdate(cr));
        if (!customAttributeList.contains(cr)) customAttributeList.add(cr);
    }
    public void deleteCustomAttribute(CustomAttribute cr){
        if (customAttributeList.contains(cr)) {
            customAttributeList.remove(cr);
        
            HibernateUtil.inTransaction(s -> s.delete(cr));
        }
        
    }
    
    public Set<Wave> getWaveByBib(String bib) {
        AlphanumericComparator comp = new AlphanumericComparator(); 
        
        Set<Wave> waves = new HashSet<>();
        Map raceMap = new HashMap(); 
        
        logger.debug("Only one wave to assign them to...");

        // If there is only one...
        if (RaceDAO.getInstance().listWaves().size() == 1) {
            logger.debug("Only one wave to assign them to...");
            waves.add(RaceDAO.getInstance().listWaves().get(0));
            return waves;
        }
        
        RaceDAO.getInstance().listWaves().forEach(i -> {
            if (i.getWaveAssignmentMethod() == WaveAssignment.BIB) {
                String start = i.getWaveAssignmentStart(); 
                String end = i.getWaveAssignmentEnd(); 
                if (!(start.isEmpty() && end.isEmpty()) && (comp.compare(start, bib) <= 0 || start.isEmpty()) && (comp.compare(end, bib) >= 0 || end.isEmpty())) {
                    if(!raceMap.containsKey(i.getRace())) {
                        //logger.debug("Bib " + bibTextField.getText() + " matched wave " + i.getWaveName() + " results: "+ comp.compare(start, bibTextField.getText()) + " and " + comp.compare(end, bibTextField.getText()) );
                        raceMap.put(i.getRace(), true); 
                        waves.add(i); 
                    }
                }
            }
        });
        
        return waves; 
    }
} 

