/*
 * Copyright (C) 2024 John Garner <segfaultcoredump@gmail.com>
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

import org.pikatimer.participant.Participant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javafx.beans.property.ObjectProperty;
import javafx.beans.property.SimpleObjectProperty;
import javafx.collections.FXCollections;
import javafx.collections.ListChangeListener;
import javafx.collections.ObservableList;
import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OneToOne;
import jakarta.persistence.Table;
import org.hibernate.annotations.DynamicUpdate;
import org.hibernate.annotations.GenericGenerator;
import org.hibernate.annotations.Parameter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 *
 * @author John Garner <segfaultcoredump@gmail.com>
 */

@Entity
@DynamicUpdate
@Table(name="race_sex_groups")
public class SexGroups {
    private static final Logger logger = LoggerFactory.getLogger(SexGroups.class);
    
    private Integer raceID;
    
    private Race race;
    
    private SexHandling sexHandling = SexHandling.OFI; 
    private final ObjectProperty<SexHandling> sexHandlingProperty = new SimpleObjectProperty(sexHandling);
    
    private final ObservableList<SexCode> sexCodeObservableList = FXCollections.observableArrayList(SexCode.extractor());
    private List<SexCode> sexCodeList;
    // Replaced as a whole. The reports read it in the background.
    private volatile Map<String,String> sexCodeMap = Map.of();

    public SexGroups() {
        sexCodeObservableList.addListener((ListChangeListener<SexCode>) c -> {rebuildSexCodeMap(); });
    
        
    }
    
    public void clone(SexGroups src){
        setHandling(src.sexHandling);
        sexCodeList = new ArrayList();
        sexCodeObservableList.clear();
        src.sexCodeListProperty().forEach(sc -> {
            SexCode newSC = new SexCode();
            newSC.setCode(sc.getCode());
            newSC.setLabel((sc.getLabel()));
            sexCodeList.add(newSC);
        });
        sexCodeObservableList.addAll(getSexCodeList());
        rebuildSexCodeMap();
    }
    
    @Id
    @GenericGenerator(name = "sex_generator", strategy = "foreign", 
	parameters = @Parameter(name = "property", value = "race"))
    @GeneratedValue(generator = "sex_generator")
    @Column(name = "race_id", unique = true, nullable = false)
    public Integer getRaceID() {
        return raceID; 
    }
    public void setRaceID(Integer r) {
        raceID = r;
    }
    
    @OneToOne(mappedBy = "sexGroups")
    public Race getRace() {
        return race;
    }
    public void setRace(Race r) {
        race=r;
    }
    
   
    @Enumerated(EnumType.STRING)
    @Column(name="handling_method")
    public SexHandling getHandling() {
        return sexHandling;
    }
    public void setHandling(SexHandling s) {
        
        if (s != null && (sexHandling == null || ! sexHandling.equals(s)) ){
            
            sexHandling = s;
            sexHandlingProperty.set(sexHandling);
        }
    }
    public ObjectProperty<SexHandling> statusProperty(){
        return sexHandlingProperty;
    }

    public void rebuildSexCodeMap() {
        Map<String,String> codes = new HashMap<>();
        sexCodeObservableList.forEach(sc -> {
            codes.put(sc.getCode(), sc.getLabel());
        });
        sexCodeMap = codes;
    }
    
    public String getLabelFromCode(String c){
        return sexCodeMap.containsKey(c)?sexCodeMap.get(c):c;
    }
    
    @ElementCollection(fetch = FetchType.LAZY)
    @CollectionTable(
          name="race_sex_group_code_map",
          joinColumns=@JoinColumn(name="race_id")
    )
    protected List<SexCode> getSexCodeList(){
        return sexCodeList;
    }
    protected void setSexCodeList(List<SexCode> l){
        sexCodeList = l;
    }
    
    public ObservableList<SexCode> sexCodeListProperty(){
        if (sexCodeObservableList.isEmpty() && getSexCodeList() != null && ! getSexCodeList().isEmpty() ) {
            sexCodeObservableList.addAll(getSexCodeList());
            rebuildSexCodeMap();
        }
        return sexCodeObservableList;
    }
    
    public void addSexCode(SexCode sc){
        logger.debug("SexGroups:addSexCode() called");
        sexCodeObservableList.add(sc);
        sexCodeList = sexCodeObservableList;
    }
    
    public void removeSexCode(SexCode sc){
        logger.debug("SexGroups:removeSexCode() called");
        sexCodeObservableList.remove(sc);
        sexCodeList = sexCodeObservableList;
    }
    
    // Only used for awards, so an award sex override replaces the registered one
    List<String> listSexGroups(Participant p){
        String sex = p.getAwardSex();
        List<String> s = new ArrayList();
        switch(sexHandling) {
            case OFI -> {
                //"Open/Female (Inclusive)")
                s.add("Open");
                if (sex.startsWith("F")) s.add(getLabelFromCode(sex));
            }
            case OFE -> {
                // "Open/Female (Exclusive)"),
                if (sex.startsWith("F")) s.add(getLabelFromCode(sex));
                else s.add("Open");
            }
            case ALL -> {
                // "Awards for each value"),
                if (! sex.isEmpty()) s.add(getLabelFromCode(sex));
            }
            case MF -> {
                // "M/F Only");
                if (sex.startsWith("M") || sex.startsWith("F")) s.add(getLabelFromCode(sex));
            } 
        }
        return s;
    }

    Boolean eligibilityFilter(Participant p) {
        String sex = p.getAwardSex();
        switch(sexHandling) {
            case OFI: //"Open/Female (Inclusive)")
            case OFE: // "Open/Female (Exclusive)"),
                return true;
            case ALL: // "Awards for each value"),
                if (sex.isEmpty()) return false;
                return true;
            case MF: // "M/F Only");              
                if (sex.startsWith("M") || sex.startsWith("F")) return true;
                return false; 
        }
        return true;
    }
    
}