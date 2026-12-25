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
package org.pikatimer.race;

import org.pikatimer.results.LiveScores;
import org.pikatimer.timing.Segment;
import org.pikatimer.timing.Split;
import org.pikatimer.util.HibernateUtil;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import javafx.beans.Observable;
import javafx.beans.property.ObjectProperty;
import javafx.beans.property.SimpleObjectProperty;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 *
 * @author jcgarner
 */
public class RaceDAO {
    private static final Logger logger = LoggerFactory.getLogger(RaceDAO.class);
    
    private static final ObservableList<Race> raceList =FXCollections.observableArrayList( e -> new Observable[] {e.raceNameProperty()});
    private static final ObservableList<Wave> waveList =FXCollections.observableArrayList(Wave.extractor());
    private static final Map<Integer,Wave> waveMap = new HashMap();
    private Map<Integer,Split> splitMap = new HashMap();
    
    // This is mostly precautionary just in case we put the initial race
    // loading into a background thread for whatever reason
    final CountDownLatch racesLoadedLatch = new CountDownLatch(1);

    public Split getSplitByID(Integer splitID) {
        return splitMap.get(splitID);
    }
    
    /**
    * SingletonHolder is loaded on the first execution of Singleton.getInstance() 
    * or the first access to SingletonHolder.INSTANCE, not before.
    */
    private static class SingletonHolder { 
            private static final RaceDAO INSTANCE = new RaceDAO();
    }

    public static RaceDAO getInstance() {
        
            return SingletonHolder.INSTANCE;
    }
    
    public void addRace(Race r) {
        HibernateUtil.inTransaction(s -> s.save(r));
        raceList.add(r);
    }
    

    
    public void addSplit (Split w) {
        Race r = w.getRace();
        HibernateUtil.inTransaction(s -> s.save(w));
        r.addSplit(w);
        logger.trace("Adding Split id: " + w.getID() + "to" + w.getRace().getRaceName());
        updateSplitOrder(r);
        splitMap.put(w.getID(), w);
    }

    
    void refreshRaceList() { 
        List<Race> list = new ArrayList<>();
        logger.debug("RacedAO.refreshRaceList() Starting the query");
        
        try {  
            list = HibernateUtil.fromTransaction(s -> {
                List<Race> races = s.createQuery("from Race order by ID", Race.class).list();
                races.forEach(r -> {
                    AgeGroups ag = r.getAgeGroups();
                    if (ag != null) ag.getCustomIncrementsList();
                    // Loads the labels. The award reports need them even if nobody opened the Awards tab
                    if (r.getSexGroups() != null) r.getSexGroups().sexCodeListProperty();
                });
                return races;
            });
            logger.debug("Race List size: " + list.size());
        } catch (Exception e) {
            logger.error("Unable to load the races", e);
        } 
        
        logger.trace("RaceDAO::refreshRaceList() Returning the list");
        if(!raceList.isEmpty())
            raceList.clear();
        raceList.addAll(list);
        splitMap = new HashMap();
        raceList.forEach(r -> r.getSplits().forEach(sp -> splitMap.put(sp.getID(),sp)));
        
        racesLoadedLatch.countDown();
    }     
    
    public ObservableList<Race> listRaces() { 
        if(raceList.size() < 1)  refreshRaceList();
        return raceList;
    }      
    
    
    public void addWave(Wave w) {
        HibernateUtil.inTransaction(s -> s.save(w));
        if (w.getRace() != null) w.getRace().addWave(w);
        logger.trace("Adding Wave id: " + w.getID() + "to" + w.getRace().getRaceName());
        waveList.add(w); 
        waveMap.put(w.getID(), w);
    }
    
    public void removeWave(Wave w) {
        HibernateUtil.inTransaction(s -> s.delete(w));
        w.getRace().removeWave(w); 
        waveList.remove(w);
        waveMap.remove(w.getID());
    }
    
    public void updateWave (Wave w) {
        HibernateUtil.inTransaction(s -> s.update(w));
                //refreshWaveList(); 

    } 
    
    public Wave getWaveByID(int id) {
        //logger.trace("getWaveByID: racesLoadedLatch is now " + racesLoadedLatch.getCount());
        try {
            racesLoadedLatch.await();
        } catch (InterruptedException ex) {
            logger.warn("Interrupted...",ex);
        }
        if (waveMap.isEmpty()) refreshWaveList(); 
        return waveMap.get(id); 
    }
    
    public Race getRaceByID (int id){
        ObjectProperty<Race> result = new SimpleObjectProperty();
        listRaces().forEach(r -> {
            if (r.getID().intValue() == id) result.set(r);
        });
        return result.get();
    }
    
    
    public void refreshWaveList() { 
        
        if (waveMap.isEmpty()) {
            waveList.clear();
            waveMap.clear();
            raceList.forEach( r -> {
                waveList.addAll(r.getWaves()); 
            });
            waveList.forEach(w -> {
                    waveMap.put(w.getID(), w);
            });
        }
    }     
    
    public ObservableList<Wave> listWaves() { 
        if(waveList.isEmpty())  refreshWaveList();
        logger.trace("ListWaves for " + waveList.size());
        //refreshWaveList(); 
        
        return waveList; 
    } 
    
    public void removeRace(Race r) {
        HibernateUtil.inTransaction(s -> s.delete(r));
        raceList.remove(r);
        waveList.removeAll(r.getWaves());
        r.getWaves().forEach(w -> waveMap.remove(w.getID()));
        r.getSplits().forEach(sp -> splitMap.remove(sp.getID()));
    }      
    

    
    public void removeSplit(Split w) {
        HibernateUtil.inTransaction(s -> s.delete(w));
        splitMap.remove(w.getID());
        Race r = w.getRace(); 
        r.removeSplit(w);
        updateSplitOrder(r);
    }
 
    public void clearAll() {
        removeRaces(raceList);
        addRace(new Race()); 
    }
    public void removeRaces(ObservableList<Race> removeList) {
        HibernateUtil.inTransaction(s -> HibernateUtil.forEach(s, removeList, s::delete));

        //Platform.runLater(() -> {
                refreshRaceList();
        //    });
    }  
    
    public void updateRace(Race tl) {
        HibernateUtil.inTransaction(s -> s.update(tl));
        LiveScores.request(tl.getID());
     }
    
    public void updateAwardCategory(AwardCategory a){
        HibernateUtil.inTransaction(s -> s.saveOrUpdate(a));
    }
    
    public void removeAwardCategory(AwardCategory a){
        HibernateUtil.inTransaction(s -> s.delete(a));
    }

    
    public void updateSplit (Split sp) {
        HibernateUtil.inTransaction(s -> s.update(sp));
        updateSplitOrder(sp.getRace());
        LiveScores.request(sp.getRace().getID());
     }
    
    public void updateSplitOrder(Race r) {
        r.splitsProperty().sort((a,b) -> a.getSplitDistance().compareTo(b.getSplitDistance()));
        r.splitsProperty().stream().forEach((item) -> {
            logger.trace(r.getRaceName() + " has " + item.getSplitName() + " at " + r.getSplits().indexOf(item));
            item.splitPositionProperty().set(r.splitsProperty().indexOf(item)+1);
        });
        HibernateUtil.inTransaction(s -> r.splitsProperty().forEach(s::update));
    }
    
    public void updateSegment(Segment seg){
        HibernateUtil.inTransaction(s -> s.saveOrUpdate(seg));
    }
    public void removeSegment (Segment seg) {
        HibernateUtil.inTransaction(s -> s.delete(seg));
        Race r = seg.getRace(); 
        r.removeRaceSegment(seg);
        updateSplitOrder(r);
    }
    
    public void upsertCourseRecord(CourseRecord cr){
        HibernateUtil.inTransaction(s -> s.saveOrUpdate(cr));
    }
    public void clearCourseRecords(Race race) {
        HibernateUtil.inTransaction(s -> HibernateUtil.forEach(s, race.getCourseRecords(), s::delete));
    }
}
