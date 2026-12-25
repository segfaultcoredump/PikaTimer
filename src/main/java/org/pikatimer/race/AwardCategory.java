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

import org.pikatimer.results.ProcessedResult;
import org.pikatimer.participant.Participant;
import org.pikatimer.participant.ParticipantDAO;
import org.pikatimer.results.ResultsDAO;
import org.pikatimer.timing.Segment;
import org.pikatimer.timing.Split;
import org.pikatimer.util.DurationParser;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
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
import javafx.util.Pair;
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
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import org.hibernate.annotations.DynamicUpdate;
import org.hibernate.annotations.GenericGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 *
 * @author John Garner <segfaultcoredump@gmail.com>
 */
@Entity
@DynamicUpdate
@Table(name="race_award_categories")
public class AwardCategory {
    private RaceAwards raceAward;
    
    private static final Logger logger = LoggerFactory.getLogger(AwardCategory.class);

    @Override
    public String toString() {
        return nameProperty.getValueSafe();
    }
    
    private final IntegerProperty IDProperty = new SimpleIntegerProperty();
    private final StringProperty uuidProperty = new SimpleStringProperty(java.util.UUID.randomUUID().toString());
    private final StringProperty nameProperty = new SimpleStringProperty("New Award");
    private final IntegerProperty priorityProperty = new SimpleIntegerProperty();
    private final ObjectProperty<AwardCategoryType> typeProperty = new SimpleObjectProperty(AwardCategoryType.OVERALL);
    private final ObjectProperty<AwardDepthType> depthTypeProperty = new SimpleObjectProperty(AwardDepthType.FIXED);
    private final BooleanProperty pullProperty = new SimpleBooleanProperty(true);
    private final BooleanProperty chipProperty = new SimpleBooleanProperty(true);
    private final BooleanProperty visibleAwardsProperty = new SimpleBooleanProperty(true);
    private final BooleanProperty visibleOverallProperty = new SimpleBooleanProperty(true);
    
    private final IntegerProperty depthProperty = new SimpleIntegerProperty(3);
    private final IntegerProperty mastersAgeProperty = new SimpleIntegerProperty(40);
    private final ObservableList<AwardDepth> customDepthObservableList = FXCollections.observableArrayList(AwardDepth.extractor());
    
    private List<AwardFilter> filters;
    private Set<String> splitBy;
    
    private List<AwardDepth> customDepthList;
    
    // Custom Type Attributes
    private final BooleanProperty customFilteredProperty = new SimpleBooleanProperty(false);
    private final ObservableList<AwardFilter> filtersObservableList = FXCollections.observableArrayList(AwardFilter.extractor());
    
    private final IntegerProperty timingPointIDProperty = new SimpleIntegerProperty(0);
    private final StringProperty timingPointTypeProperty = new SimpleStringProperty("FINISH");
    
    private final BooleanProperty customSubdivideProperty = new SimpleBooleanProperty(false);
    private final ObservableList<String> subdivideListProperty = FXCollections.observableArrayList();
    
    private final BooleanProperty skewedProperty = new SimpleBooleanProperty(false);
    private final StringProperty skewOpProperty = new SimpleStringProperty("ADD");
    private final IntegerProperty skewAttributeProperty = new SimpleIntegerProperty(-1);


    public AwardCategory() {
        
    }
    
    public void clone(AwardCategory source){
        nameProperty.set(source.getName());
        priorityProperty.set(source.getPriority());
        typeProperty.set(source.getType());
        depthTypeProperty.set(source.getDepthType());
        pullProperty.set(source.getPull());
        chipProperty.set(source.getChip());
        visibleAwardsProperty.set(source.getVisible());
        visibleOverallProperty.set(source.getVisibleOverall());
        depthProperty.set(source.getDepth());
        mastersAgeProperty.set(source.getMastersAge());
        
        // Go through the property methods, they fill the lists from the database
        source.customDepthProperty().forEach(d -> {
            AwardDepth a = new AwardDepth();
            a.setDepth(d.getDepth());
            a.setStartCount(d.getStartCount());
            a.endCountProperty().set(d.endCountProperty().get());
            customDepthObservableList.add(a);
            customDepthList = customDepthObservableList;
        });
        
        
        source.filtersProperty().forEach(d -> {
           AwardFilter f = new AwardFilter();
           f.clone(d);
           filtersObservableList.add(f);
        });
        filters = filtersObservableList; 
        
        
        subdivideListProperty.addAll(source.subDivideProperty());
        updateSubdivideList();
        
        customFilteredProperty.set(source.getFiltered());
        
            
        
        customSubdivideProperty.set(source.getSubdivided());
        
        
        
        skewedProperty.set(source.getSkewed());
        skewOpProperty.set(source.getSkewType());
        skewAttributeProperty.set(source.getSkewAttribute());
        

        
        if (source.getTimingPointType().equalsIgnoreCase("FINISH")){
            timingPointIDProperty.set(0);
            timingPointTypeProperty.set("FINISH");
        } else if (source.getTimingPointType().equalsIgnoreCase("SPLIT")) {
            List<Split> src = source.raceAward.getRace().getSplits();
            List<Split> dest = raceAward.getRace().getSplits();
            for(int i = 1; i < src.size(); i++){
                if(src.get(i).getID() == source.timingPointIDProperty.get()) {
                    timingPointIDProperty.set(dest.get(i).getID());
                    timingPointTypeProperty.set("SPLIT");
                }
            }
        } else if (source.getTimingPointType().equalsIgnoreCase("SEGMENT")) {
            List<Segment> src = source.raceAward.getRace().getSegments();
            List<Segment> dest = raceAward.getRace().getSegments();
            for(int i = 0; i < src.size(); i++){
                if(src.get(i).getID() == source.timingPointIDProperty.get()) {
                    timingPointIDProperty.set(dest.get(i).getID());
                    timingPointTypeProperty.set("SEGMENT");
                }
            }
        } 
        
                
    }
    
    @Id
    @GenericGenerator(name="award_category_id" , strategy="increment")
    @GeneratedValue(generator="award_category_id")
    @Column(name="ID")
    public Integer getID() {
        return IDProperty.getValue(); 
    }
    public void setID(Integer id) {
        IDProperty.setValue(id);
    }
    public IntegerProperty idProperty() {
        return IDProperty; 
    }
 
    //    uuid varchar,
    @Column(name="uuid")
    public String getUUID() {
       // logger.debug("RaceReport UUID is " + uuidProperty.get());
        return uuidProperty.getValue(); 
    }
    public void setUUID(String  uuid) {
        uuidProperty.setValue(uuid);
        logger.trace("RaceReport UUID is now " + uuidProperty.get());
    }
    public StringProperty uuidProperty() {
        return uuidProperty; 
    }
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "RACE_ID",nullable=false)
    public RaceAwards getRaceAward() {
        return raceAward;
    }
    public void setRaceAward(RaceAwards r) {
        raceAward=r;
    }
    
    @Column(name="category_name")
    public String getName() {
        logger.trace("getName() returning " + nameProperty.getValueSafe());
        return nameProperty.getValueSafe(); 
    }
    public void setName(String i) {
        nameProperty.setValue(i);
    }
    public StringProperty nameProperty() {
        return nameProperty;
    }
    
    @Column(name="category_priority")
    public Integer getPriority() {
        logger.trace("getPriority returning " + priorityProperty.getValue());
        return priorityProperty.getValue();
    }
    public void setPriority(Integer i) {
        priorityProperty.setValue(i);
    }
    public IntegerProperty priorityProperty() {
        return priorityProperty;
    }
    
    @Enumerated(EnumType.STRING)
    @Column(name="award_type")
    public AwardCategoryType getType(){
        return typeProperty.getValue();
    }
    public void setType(AwardCategoryType t) {
        typeProperty.setValue(t); 
    }
    
    public ObjectProperty<AwardCategoryType> typeProperty(){
        return typeProperty;
    }
    
    @Column(name="pull")
    public Boolean getPull(){
        return pullProperty.getValue();
    }
    public void setPull(Boolean t) {
        pullProperty.setValue(t); 
    }
    
    public BooleanProperty pullProperty(){
        return pullProperty;
    }
    
    @Column(name="chip")
    public Boolean getChip(){
        return chipProperty.getValue();
    }
    public void setChip(Boolean t) {
        chipProperty.setValue(t); 
    }
    
    public BooleanProperty chipProperty(){
        return chipProperty;
    }
    
    //visibleAwardsProperty
    @Column(name="visible")
    public Boolean getVisible(){
        return visibleAwardsProperty.getValue();
    }
    public void setVisible(Boolean t) {
        visibleAwardsProperty.setValue(t); 
    }
    
    public BooleanProperty visibleProperty(){
        return visibleAwardsProperty;
    }
    
    //visibleOverallProperty
    @Column(name="visible_overall")
    public Boolean getVisibleOverall(){
        return visibleOverallProperty.getValue();
    }
    public void setVisibleOverall(Boolean t) {
        visibleOverallProperty.setValue(t); 
    }
    
    public BooleanProperty visibleOverallProperty(){
        return visibleOverallProperty;
    }
    
    //timing_point_type varchar,
    @Column(name="timing_point_type")
    public String getTimingPointType() {
        logger.trace("getTimingPointType() returning " + timingPointTypeProperty.getValueSafe());
        return timingPointTypeProperty.getValueSafe(); 
    }
    public void setTimingPointType(String i) {
        timingPointTypeProperty.setValue(i);
    }
    public StringProperty timingPointTypeProperty() {
        return timingPointTypeProperty;
    }
    //timing_point_value int,
    @Column(name="timing_point_value")
    public Integer getTimingPointID() {
        logger.trace("getTimingPointID returning " + timingPointIDProperty.getValue());
        return timingPointIDProperty.getValue();
    }
    public void setTimingPointID(Integer i) {
        timingPointIDProperty.setValue(i);
    }
    public IntegerProperty timingPointIDProperty() {
        return timingPointIDProperty;
    }
            
    @Enumerated(EnumType.STRING)
    @Column(name="depth_type")
    public AwardDepthType getDepthType(){
        return depthTypeProperty.getValue();
    }
    public void setDepthType(AwardDepthType t) {
        depthTypeProperty.setValue(t); 
    }
    
    public ObjectProperty<AwardDepthType> depthTypeProperty(){
        return depthTypeProperty;
    }
    
    @Column(name="category_depth")
    public Integer getDepth() {
        logger.debug("AwardCategory.getDepth(): returning " + depthProperty.getValue());
        return depthProperty.getValue();
    }
    public void setDepth(Integer i) {
        logger.debug("AwardCategory.setDepth(): " + i);
        depthProperty.setValue(i);
    }
    public IntegerProperty depthProperty() {
        return depthProperty;
    }
    
    @Column(name="masters_age")
    public Integer getMastersAge() {
        logger.debug("AwardCategory.mastersAge(): returning " + mastersAgeProperty.getValue());
        return mastersAgeProperty.getValue();
    }
    public void setMastersAge(Integer i) {
        logger.debug("AwardCategory.setDepth(): " + i);
        mastersAgeProperty.setValue(i);
    }
    public IntegerProperty mastersAgeProperty() {
        return mastersAgeProperty;
    }
    
    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(
          name="race_award_category_depths",
          joinColumns=@JoinColumn(name="ac_id")
    )
    protected List<AwardDepth> getCustomDepthList(){
        return customDepthList;
    }
    protected void setCustomDepthList(List<AwardDepth> i){
        customDepthList = i;
    }
    
    public ObservableList<AwardDepth> customDepthProperty(){
        if (customDepthObservableList.isEmpty() && customDepthList != null && ! customDepthList.isEmpty() ) {
            customDepthObservableList.addAll(customDepthList);
            recalcCustomDepths();
        }
        return customDepthObservableList;
    }
    
    public void addCustomDepth(AwardDepth i){
        logger.debug("addCustomDepth called");
        customDepthObservableList.add(i);
        recalcCustomDepths();
        customDepthList = customDepthObservableList;
    }
    
    public void removeCustomDepth(AwardDepth i){
        customDepthObservableList.remove(i);
        recalcCustomDepths();
        customDepthList = customDepthObservableList;
    }
    
    public void recalcCustomDepths(){
        customDepthObservableList.sort((i1, i2) -> i1.getStartCount().compareTo(i2.getStartCount()));
        for (int i=0; i < customDepthObservableList.size(); i++) {
            if (i == customDepthObservableList.size() -1) customDepthObservableList.get(i).endCountProperty().setValue("∞");
            else customDepthObservableList.get(i).endCountProperty().setValue(Integer.toString(customDepthObservableList.get(i+1).getStartCount() - 1));
        }
    }
    
    @Column(name="filter")
    public Boolean getFiltered(){
        return customFilteredProperty.getValue();
    }
    public void setFiltered(Boolean t) {
        customFilteredProperty.setValue(t); 
    }
    
    public BooleanProperty filteredProperty(){
        return customFilteredProperty;
    }
    
    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(
          name="race_award_category_filters",
          joinColumns=@JoinColumn(name="ac_id")
    )
    protected List<AwardFilter> getFilterList(){
        return filters;
    }
    protected void setFilterList(List<AwardFilter> i){
        filters = i;
    }
    
    public ObservableList<AwardFilter> filtersProperty(){
        if (filtersObservableList.isEmpty() && filters != null && ! filters.isEmpty() ) {
            filtersObservableList.addAll(filters);
        }
        return filtersObservableList;
    }
    
    public void addFilter(AwardFilter a){
        filtersObservableList.add(a);
        filters = filtersObservableList;
    }
    public void deleteFilter(AwardFilter a){
        filtersObservableList.remove(a);
        filters = filtersObservableList;
    }
    
    @Column(name="subdivide")
    public Boolean getSubdivided(){
        return customSubdivideProperty.getValue();
    }
    public void setSubdivided(Boolean t) {
        customSubdivideProperty.setValue(t); 
    }
    
    public BooleanProperty subdivideProperty(){
        return customSubdivideProperty;
    }
    
    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(
          name="race_award_category_subdivide_list",
          joinColumns=@JoinColumn(name="ac_id")
    )
    @Column(name="attribute")
    protected Set<String> getSubDivideList(){
        return splitBy;
    }
    protected void setSubDivideList(Set<String> i){
        splitBy = i;
    }
    public ObservableList<String> subDivideProperty(){
        if (subdivideListProperty.isEmpty() && splitBy != null && ! splitBy.isEmpty() ) {
            subdivideListProperty.addAll(splitBy);
        }
        return subdivideListProperty;
    }
    public void updateSubdivideList(){
        splitBy = new HashSet();
        splitBy.addAll(subdivideListProperty);
        splitBy.forEach(s -> {logger.debug("AwardCategory subdivide category: " + s);});
    }
    
    @Column(name="skew")
    public Boolean getSkewed(){
        return skewedProperty.getValue();
    }
    public void setSkewed(Boolean t) {
        skewedProperty.setValue(t); 
    }
    
    public BooleanProperty skewedProperty(){
        return skewedProperty;
    }
    
    @Column(name="skew_type")
    public String getSkewType() {
        logger.trace("getSkewType() returning " + skewOpProperty.getValueSafe());
        return skewOpProperty.getValueSafe(); 
    }
    public void setSkewType(String i) {
        skewOpProperty.setValue(i);
    }
    public StringProperty skewTypeProperty() {
        return skewOpProperty;
    }        
            
    @Column(name="skew_attribute")
    public Integer getSkewAttribute() {
        return skewAttributeProperty.getValue(); 
    }
    public void setSkewAttribute(Integer id) {
        skewAttributeProperty.setValue(id);
    }
    public IntegerProperty skewAttributeProperty() {
        return skewAttributeProperty; 
    }
    
    // What a contender's award time is measured by, worked out once per run
    private record AwardTimer(String timingPoint, Integer timeID, boolean chip, Integer skewAttribute, boolean negativeSkew) {
        
        // null if they don't have a time there
        Duration baseTime(ProcessedResult r) {
            return switch (timingPoint) {
                case "SPLIT" -> r.getSplit(timeID);
                case "SEGMENT" -> r.getSegmentTime(timeID);
                default -> chip ? r.getChipFinish() : r.getGunFinish();
            };
        }
        
        Duration awardTime(ProcessedResult r) {
            Duration time = baseTime(r);
            if (skewAttribute == null) return time;
            
            String skew = r.getParticipant().getCustomAttribute(skewAttribute).getValueSafe();
            if (! DurationParser.parsable(skew)) return time;
            return negativeSkew ? time.minus(DurationParser.parse(skew)) : time.plus(DurationParser.parse(skew));
        }
    }
    
    // Which awards are they in the running for? 
    // Usually one, but with the "Open/Female Inclusive" SexHandling option a F is in _both_ Open and Female.
    private static List<String> subCategories(Participant p, String agCode, List<String> splitBy, Race race) {
        List<String> categories = List.of("");
        
        for (String attrib: splitBy) {
            List<String> values;
            if (attrib.startsWith("sex")) {
                values = race.getSexGroups().listSexGroups(p);
                // We should never get here because they should have been filtered out already
                if (values.isEmpty()) values = List.of(""); 
            } else if (attrib.equals("AG")) values = List.of(agCode);
            else if (attrib.matches("^\\d+$")) values = List.of(p.getCustomAttribute(Integer.valueOf(attrib)).getValueSafe());
            else values = List.of(Objects.requireNonNullElse(p.getNamedAttribute(attrib), ""));
            
            List<String> next = new ArrayList<>();
            for (String c: categories) values.forEach(v -> next.add(c + v + " "));
            categories = next;
        }
        return categories.stream().map(String::trim).toList();
    }
    
    // How many are in the running for each of the sub categories?
    // Used to figure out how deep the awards go
    private Map<String,Integer> countField(List<AwardFilter> processFilters, List<String> processSplitBy, Race race) {
        ParticipantDAO participantDAO = ParticipantDAO.getInstance();
        List<Participant> field;
        
        if (AwardDepthType.BYREG.equals(depthTypeProperty.get())) {
            field = participantDAO.listParticipants().stream()
                .filter(p -> p.wavesObservableList().stream().anyMatch(w -> w != null && race.equals(w.getRace())))
                .collect(Collectors.toList());
        } else {
            field = ResultsDAO.getInstance().copyResults(race.getID()).stream()
                .map(r -> participantDAO.getParticipantByBib(r.getBib()))
                .filter(Objects::nonNull) // bib was changed or the participant was removed
                .collect(Collectors.toList());
        }
        
        Map<String,Integer> counts = new HashMap<>();
        field.stream()
            .filter(RaceAwards::isEligible)
            .filter(p -> processFilters.stream().allMatch(f -> f.filter(p, race)))
            .forEach(p -> subCategories(p, race.getAgeGroups().ageToAGString(p.getAge()), processSplitBy, race)
                .forEach(c -> counts.merge(c, 1, Integer::sum)));
        return counts;
    }
    
    // We send back a Pair consisting for a map of the subCategory to the winners
    // and a list of results elliglble for downstream awards.
    public Pair<Map<String,List<AwardWinner>>,List<ProcessedResult>> process(List<ProcessedResult> pr){
        
        // These are always our own copies. The saved filters belong to the user. 
        List<AwardFilter> processFilters = new ArrayList<>();
        List<String> processSplitBy = new ArrayList<>();
        
        String timingPoint = "FINISH";
        Integer timeID = 0;
        Race race = raceAward.getRace();
    
        logger.debug("Processing " + typeProperty.toString() + " " + nameProperty.getValueSafe());
        // What is going on here...
        
        // The "pr" list is the contenders for the award
        // Let's make a copy for downstream contenders
        List<ProcessedResult> downstreamContenders = new ArrayList<>(pr);

        // if we are not a Custom award type, setup some default
        // filters and splitBy arrays.
        switch (typeProperty.get()) {
            case OVERALL -> processSplitBy.add("sex");
            case MASTERS -> {
                processFilters.add(new AwardFilter("age",">=",mastersAgeProperty.getValue().toString()));
                processSplitBy.add("sex");
            }
            case AGEGROUP -> processSplitBy.addAll(List.of("sex","AG"));
            default -> {
                logger.debug("Custom Award: " + typeProperty.getName());
                if (filters != null && customFilteredProperty.get()) processFilters.addAll(filters);
                if (splitBy != null && customSubdivideProperty.get()) processSplitBy.addAll(splitBy);
                
                timingPoint = timingPointTypeProperty.getValueSafe();
                if (timingPoint.equals("SPLIT")) {
                    // If the split is gone then nobody has a time for it
                    timeID = race.getSplits().stream()
                        .filter(s -> s.getID().equals(timingPointIDProperty.getValue()))
                        .map(Split::getPosition).findFirst().orElse(-1);
                } else if (timingPoint.equals("SEGMENT")) {
                    timeID = timingPointIDProperty.getValue();
                }
            }
        }
        // The attribute is "sex-gender" if it is picked for a custom award
        if (processSplitBy.stream().anyMatch(a -> a.startsWith("sex"))) processFilters.add(AwardFilter.sexGroup());
        
        AwardTimer timer = new AwardTimer(timingPoint, timeID, chipProperty.get(), 
            skewedProperty.get() ? skewAttributeProperty.getValue() : null, "-".equals(skewOpProperty.get()));
            
        // Step 1: filter
        // We assume that the list we have already filtered
        // all DNF's, DQ's, and folks with no finish times. 
        // Then filter by whatever the overall filter is (if any);
        // Step 2: sort by award time
        // The result our own copy to screw with
        List<ProcessedResult> contendersList = pr.stream()
            .filter(p -> processFilters.stream().allMatch(f -> f.filter(p,race)))
            .filter(p -> timer.baseTime(p) != null)
            .sorted(Comparator.comparing(timer::awardTime).thenComparing(ProcessedResult::getChipFinish))
            .collect(Collectors.toList());
        
        // Step 3: Split
        Map<String,List<ProcessedResult>> contendersMap = new HashMap<>();
        contendersList.forEach(r -> {
            subCategories(r.getParticipant(), r.getAGCode(), processSplitBy, race)
                .forEach(c -> contendersMap.computeIfAbsent(c, k -> new ArrayList<>()).add(r));
        });
        
        // Step 4: calculate award depths
        Map<String,Integer> depthMap = new HashMap<>();
        if (AwardDepthType.FIXED.equals(depthTypeProperty.get()))
            contendersMap.keySet().forEach(k -> {depthMap.put(k, depthProperty.getValue());});
        else { // Oh god, 
            // first, figure oout how many folks are in play
            Map<String,Integer> subMap = countField(processFilters, processSplitBy, race);
            
            // now create the depthMap based on the registration numbers
            contendersMap.keySet().forEach(k -> {
                Integer count = subMap.getOrDefault(k, 0);
                if (count == 0) logger.debug("Odd, we have a contender with a sub-type of " + k + " but no registered or starting participants");
                
                Integer depth = 0;
                Integer start = -1;
                if (customDepthList != null) for(AwardDepth d: customDepthList){
                    if (count >= d.getStartCount() && d.getStartCount() > start) {
                        depth = d.getDepth();
                        start = d.getStartCount();
                    }
                }
                logger.debug("AwardDepth: for " + k + " we have " + count + " and will go " + depth);
                depthMap.put(k, depth);
            });
        }
        
        // Step 5: divy up awards by subcategory
        Map<String,List<AwardWinner>> winners = new HashMap<>();
        boolean ties = race.permitTies();
        
        contendersMap.forEach((cat, contenders) -> {
            List<AwardWinner> catWinners = new ArrayList<>();
            winners.put(cat, catWinners);
            
            String lastTime = null;
            AwardWinner prevAW = null;
            
            for (int i = 0; i < contenders.size(); i++) {
                ProcessedResult r = contenders.get(i);
                Duration awardTime = timer.awardTime(r);
                String currentTime = race.formatTime(awardTime);
                boolean tie = ties && currentTime.equals(lastTime);
                
                // Everybody who ties for the last award gets one 
                if (i >= depthMap.get(cat) && !(tie && prevAW != null)) break;
                
                AwardWinner a = new AwardWinner();
                a.awardTime = awardTime;
                a.participant = r.getParticipant();
                a.awardPlace = tie ? prevAW.awardPlace : i + 1;
                a.awardTitle = cat;
                a.processedResult = r;
                a.tie = tie;
                if (tie) prevAW.tie = true;
                catWinners.add(a);
                
                lastTime = currentTime;
                prevAW = a;
                
                // If we are pulling then remove them from downstream awards
                if(pullProperty.get()) downstreamContenders.remove(r);
            }
        });
        return new Pair(winners,downstreamContenders);
    }

    public static Callback<AwardCategory, Observable[]> extractor() {
        return (AwardCategory ac) -> new Observable[]{ac.priorityProperty};
    }

    
}
