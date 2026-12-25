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
package org.pikatimer.timing;

import org.pikatimer.participant.WaveAssigner;
import org.pikatimer.race.Race;
import org.pikatimer.race.RaceDAO;
import org.pikatimer.util.HTTPServices;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javafx.application.Platform;
import javafx.beans.Observable;
import javafx.beans.property.BooleanProperty;
import javafx.beans.property.IntegerProperty;
import javafx.beans.property.ObjectProperty;
import javafx.beans.property.SimpleBooleanProperty;
import javafx.beans.property.SimpleIntegerProperty;
import javafx.beans.property.SimpleObjectProperty;
import javafx.beans.property.SimpleStringProperty;
import javafx.beans.property.StringProperty;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.util.Callback;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import jakarta.persistence.CascadeType;
import org.hibernate.annotations.DynamicUpdate;
import org.hibernate.annotations.Fetch;
import org.hibernate.annotations.FetchMode;
import org.hibernate.annotations.GenericGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 *
 * @author jcgarner
 */
@Entity
@DynamicUpdate
@Table(name="timing_location")
public class TimingLocation {
    private static final Logger logger = LoggerFactory.getLogger(TimingLocation.class);
    
   private final IntegerProperty IDProperty = new SimpleIntegerProperty();
   private final StringProperty locationName;
   private Integer autoAssignRaceID = -1;
   private final ObservableList<Split> associatedSplits; 
   private final ObservableList<TimingLocationInput> timingInputs; 
   private static final TimingDAO timingDAO = TimingDAO.getInstance();
   
   private final BooleanProperty isAnnouncer = new SimpleBooleanProperty(false);
   List<TimingLocationInput> timingInputList = new ArrayList<>();
   
   private Duration filterStartDuration;
   private Duration filterEndDuration; 
   
   private Map<Integer,TimingLocationInput> inputMap = new HashMap();


   public TimingLocation() {
        this.locationName = new SimpleStringProperty("Not Yet Set");
        this.associatedSplits = FXCollections.observableArrayList();
        this.timingInputs = FXCollections.observableArrayList();
        this.filterEndDuration = Duration.ZERO;
        this.filterStartDuration = Duration.ZERO;
        
   }
   
    @Id
    @GenericGenerator(name="timing_location_id" , strategy="increment")
    @GeneratedValue(generator="timing_location_id")
    @Column(name="TIMING_LOCATION_ID")
    public Integer getID() {
        return IDProperty.getValue(); 
    }
    public void setID(Integer id) {
        IDProperty.setValue(id);
    }
    public IntegerProperty idProperty() {
        return IDProperty; 
    }
    
    @Column(name="TIMING_LOCATION_NAME")
    public String getLocationName() {
        return locationName.getValueSafe();
    }
    public void setLocationName(String n) {
        locationName.setValue(n);
    }
    public StringProperty LocationNameProperty() {
        return locationName;
    }
    
    @Column(name="AUTO_ASSIGN_TO_RACE_ID")
    public Integer getAutoAssignRaceID() {
        
        return autoAssignRaceID; 
    }
    public void setAutoAssignRaceID(Integer id) {
        
        if (id == null) id = -1;
        autoAssignRaceID = id;
    }
    
    /** Everybody seen at this location is put into this event. Null if there is none. */
    public Race autoAssignRace() {
        Integer raceID = autoAssignRaceID;
        return raceID < 0 ? null : RaceDAO.getInstance().getRaceByID(raceID);
    }

    // We keep two lists, one observable for JavaFX, one regular for Hibernate
    @OneToMany(mappedBy="timingLocation",cascade=CascadeType.REMOVE,fetch = FetchType.EAGER)
    @Fetch(FetchMode.SELECT)
    public List<TimingLocationInput> getInputs() {
        //return associatedSplits.sorted((Split o1, Split o2) -> o1.getPosition().compareTo(o2.getPosition()));
        return timingInputList;
    }
    public void setInputs(List<TimingLocationInput> inputs) {
        logger.trace("TimingLocation.setInputs(list) called for " + locationName + " with " + inputs.size() + " inputs"); 
        timingInputList = inputs;
        if (inputs != null) {
            timingInputs.setAll(inputs);
            timingInputs.sort((TimingLocationInput u1, TimingLocationInput u2) -> u1.getID().compareTo(u2.getID()));
        }
        logger.trace(locationName + " now has " + timingInputs.size() + " inputs");   
    }
    public ObservableList<TimingLocationInput> inputsProperty() {
        return timingInputs; 
    }
    public void addInput(TimingLocationInput t){
        logger.debug("TimingLocation.addInput called");
        timingInputs.add(t); 
        timingInputs.sort((TimingLocationInput u1, TimingLocationInput u2) -> u1.getID().compareTo(u2.getID()));
        timingInputList = new ArrayList(timingInputs); 
        logger.debug(locationName + " now has " + timingInputs.size() + " inputs");
        
    }
    public void removeInput(TimingLocationInput t){
        timingInputs.remove(t); 
        timingInputList.remove(t);
        logger.debug(locationName + " now has " + timingInputList.size() + " inputs");

    }
    
    public TimingLocationInput getInputByID(Integer id){
        ObjectProperty<TimingLocationInput> tmp = new SimpleObjectProperty();
        timingInputs.forEach(i -> {
                if (i.getID().equals(id)) tmp.set(i);
        });
        return tmp.getValue();
    }
    
    public void cookTime(CookedTimeData c) {
        if (!prepareCookedTime(c)) return;
        
        // Move to the timing location
        timingDAO.saveCookedTime(c); 
        
        // Announce the arrival of the bib if the location or the input says so
        TimingLocationInput input = getInputByID(c.getTimingLocationInputId());
        if (isAnnouncer.get() || (input != null && input.getIsAnnouncer())) HTTPServices.getInstance().publishEvent("ANNOUNCER", c.getBib());
    }
    
    /**
     * Apply the location's filters, mark the time as belonging to this 
     * location, and take care of any auto-assignment to a race. 
     * 
     * @return false if the time was filtered out and should be dropped
     */
    boolean prepareCookedTime(CookedTimeData c) {
        // Filter it
        if (!filterStartDuration.isZero() && c.getTimestamp().compareTo(filterStartDuration) < 0) {
            logger.trace("Filtering: " + c.getTimestamp() + " is less than " + filterStartDuration);
            return false;
        }
        if (!filterEndDuration.isZero() && c.getTimestamp().compareTo(filterEndDuration) > 0) {
            logger.trace("Filtering: " + c.getTimestamp() + " is more than " + filterEndDuration);

            return false;
        } 
        
        c.setTimingLocationId(this.getID());
        
        // If this is an auto-assign location, do some auto-assigning
        Race autoRace = autoAssignRace();
        if (autoRace != null) WaveAssigner.autoAssign(c.bibProperty().getValueSafe(), autoRace);
        
        return true;
    }
    
    @Column(name="filterStartDuration")
    public Long getFilterStart(){
        return filterStartDuration.toNanos();
    }
    public void setFilterStart(Long s) {
        if (s != null) {
            filterStartDuration = Duration.ofNanos(s);     
            logger.debug("FilterStart is now " + filterStartDuration);
        } 
    }
    @Transient
    public Duration getFilterStartDuration() {
        return filterStartDuration; 
    }
    
    @Column(name="filterEndDuration")
    public Long getFilterEnd(){
        return filterEndDuration.toNanos();
    }
    public void setFilterEnd(Long s) {
        if (s != null) {
            filterEndDuration = Duration.ofNanos(s);     
            logger.debug("FilterEnd is now " + filterEndDuration);
        } 
    }
    @Transient
    public Duration getFilterEndDuration() {
        return filterEndDuration; 
    }
    
    public void reprocessReads() {
        logger.debug("TimingLocation::reprocessReads: " + getLocationName());
        // All of the inputs in one pass
        timingDAO.reprocessReads(new ArrayList(timingInputs));
    }
    
    @Column(name="announcer")
    public Boolean getIsAnnouncer() {
        logger.trace("returning isBackup()");
        return isAnnouncer.getValue();
    }
    public void setIsAnnouncer(Boolean i) {
        if (i != null) { 
            isAnnouncer.setValue(i);
        }
    }
     
    public BooleanProperty announcerProperty(){
        return isAnnouncer;
    }
    
    @Override
    public String toString(){
        return getLocationName();
    }
    
    
    public static Callback<TimingLocation, Observable[]> extractor() {
        return (TimingLocation tl) -> new Observable[]{tl.LocationNameProperty()};
    }

    // Two of them are the same if they are the same row in the database. 
    // Everything else about them can be edited while they sit in a map or a list. 
    @Override
    public int hashCode() {
        return 17; // the ID changes when it is saved for the first time
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        return obj instanceof TimingLocation other && getID() != 0 && getID().equals(other.getID());
    }


}
