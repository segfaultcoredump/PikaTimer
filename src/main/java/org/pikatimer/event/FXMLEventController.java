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
package org.pikatimer.event;

import org.pikatimer.Pikatimer;
import org.pikatimer.participant.ParticipantDAO;
import org.pikatimer.race.AgeGroups;
import org.pikatimer.race.FXMLRaceDetailsController;
import org.pikatimer.race.Race;
import org.pikatimer.race.RaceAwards;
import org.pikatimer.race.RaceCopier;
import org.pikatimer.race.RaceDAO;
import org.pikatimer.race.SexCode;
import org.pikatimer.race.SexGroups;
import org.pikatimer.race.Wave;
import org.pikatimer.results.ResultsDAO;
import org.pikatimer.timing.TimeOverride;
import org.pikatimer.timing.TimingLocation;
import org.pikatimer.timing.TimingDAO;
import org.pikatimer.util.Unit;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javafx.application.Platform;
import javafx.beans.binding.Bindings;
import javafx.beans.property.SimpleStringProperty;
import javafx.beans.property.StringProperty;
import javafx.beans.value.ObservableValue;
import javafx.collections.ListChangeListener;
import javafx.collections.ObservableList;
import javafx.fxml.FXML;
import javafx.fxml.FXMLLoader;
import javafx.scene.control.Alert;
import javafx.scene.control.Alert.AlertType;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonType;
import javafx.scene.control.DatePicker;
import javafx.scene.control.ListView;
import javafx.scene.control.TableView;
import javafx.scene.control.TextField;
import javafx.scene.control.TextInputDialog;
import javafx.scene.control.cell.TextFieldListCell;
import javafx.scene.layout.VBox;
import javafx.util.StringConverter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * FXML Controller class
 *
 * @author jcgarner
 */
public class FXMLEventController {
    private static final Logger logger = LoggerFactory.getLogger(FXMLEventController.class);
    
    private final Event event = Event.getInstance();
    private EventDAO eDAO;    
    private FXMLLoader raceDetailsLoader;
    
    @FXML    private TextField eventTitle;
    @FXML    private DatePicker eventDate;
    @FXML    private VBox racesVBox;    
    @FXML    private TableView<Race> raceTableView;
    @FXML    private Button addRaceButton;
    @FXML    private Button copyRaceButton;
    @FXML    private Button removeRaceButton;    
    private ObservableList<Race> raceList;    

    @FXML    private VBox timingVBox;
    @FXML    private ListView<TimingLocation> timingLocListView;
    @FXML    private Button timingLocAddButton;
    @FXML    private Button timingLocRemoveButton;    

    private ObservableList<TimingLocation> timingLocationList;
    private TimingDAO timingLocationDAO;    
    private FXMLRaceDetailsController raceDetailsController;
    private RaceDAO raceDAO;

    //@FXML private Pane raceDetailsPane;
    @FXML    private VBox raceDetailsVBox;

    /**
     * Initializes the controller class.
     */
    @FXML
    protected void initialize() {
        logger.debug("FXMLpikaController initialize called...");
        
        eventTitle.setText(event.getEventName());
        logger.trace("FXMLpikaController initialize set title");

        //Watch for text changes... Because setOnInputMethodTextChanged does not work :-( 
        eventTitle.focusedProperty().addListener((ObservableValue<? extends Boolean> arg0, Boolean oldPropertyValue, Boolean newPropertyValue) -> {
            if (!newPropertyValue) {
                logger.trace("Textfield out focus");
                if (!eventTitle.getText().equals(event.getEventName())) {
                    setEventTitle();
                }
            }
        });


        eventDate.setValue(event.getLocalEventDate());
        eventDate.setOnAction((e) -> setEventDate());

        logger.trace("FXMLpikaController initialize set date");


        
        timingLocationDAO = TimingDAO.getInstance();
        timingLocationList = timingLocationDAO.listTimingLocations();        
        if (timingLocationList.isEmpty()) {
            timingLocationDAO.createDefaultTimingLocations();
        }
        
        timingLocListView.setItems(timingLocationList);
        
        timingLocAddButton.setOnAction((e) -> addTimingLocation());
        timingLocRemoveButton.setOnAction((e) -> removeTimingLocation());

        
        timingLocListView.setEditable(true);

        //timingLocListView.setCellFactory(TextFieldListCell.forListView(null));
        timingLocListView.setCellFactory(TextFieldListCell.forListView(new StringConverter<TimingLocation>() {
            @Override
            public TimingLocation fromString(String s) {
                TimingLocation t = new TimingLocation();
                t.setLocationName(s);
                return t;                
            }

            @Override
            public String toString(TimingLocation t) {
                if (t != null) {
                    return t.getLocationName();                    
                } else {
                    logger.warn("Timing StringConverter toString null object detected.");
                    return "";
                }
            }
        }
        ));        
        
        timingLocListView.setOnEditCommit((ListView.EditEvent<TimingLocation> t) -> {
            logger.debug("setOnEditCommit " + t.getIndex());
            if (t.getIndex() < t.getSource().getItems().size()) {
                TimingLocation tl = t.getSource().getItems().get(t.getIndex());                
                if (t.getNewValue().toString().isBlank()) {
                    // Keep the old name. It takes the Remove button to get rid of one. 
                    timingLocListView.refresh();
                } else {
                    tl.setLocationName(t.getNewValue().toString());
                    timingLocationDAO.updateTimingLocation(tl);
                }
            } else {
                logger.warn("Timing setOnEditCommit event out of index: " + t.getIndex());
            }
            timingLocAddButton.requestFocus();
            timingLocAddButton.setDefaultButton(true);
        });
        
        timingLocListView.setOnEditCancel((ListView.EditEvent<TimingLocation> t) -> {
            logger.debug("setOnEditCancel " + t.getIndex());
            timingLocAddButton.requestFocus();
            timingLocAddButton.setDefaultButton(true);
        });
        
        timingLocRemoveButton.disableProperty().bind(timingLocListView.getSelectionModel().selectedItemProperty().isNull());

        addRaceButton.setOnAction((e) -> addRace());
        removeRaceButton.setOnAction((e) -> removeRace());
        copyRaceButton.setOnAction((e) -> copyRace());
        
        removeRaceButton.disableProperty().bind(raceTableView.getSelectionModel().selectedItemProperty().isNull());
        copyRaceButton.disableProperty().bind(raceTableView.getSelectionModel().selectedItemProperty().isNull());
        
        raceDAO = RaceDAO.getInstance();
        raceList = raceDAO.listRaces();        
        Race selectedRace;
        if (raceList.isEmpty()) {
            logger.error("Race list is empty!!!  Creating default race...");
            selectedRace = new Race();            
            selectedRace.setRaceName(event.getEventName());
            selectedRace.setRaceDistance(new BigDecimal("5.0"));            
            selectedRace.setRaceDistanceUnits(Unit.KILOMETERS);
            
            AgeGroups ageGroups = new AgeGroups();
            selectedRace.setAgeGroups(ageGroups);
            RaceAwards ra = new RaceAwards();
            selectedRace.setAwards(ra);
            //raceDAO.updateRace(selectedRace);
            SexGroups sg = new SexGroups();
                    
            logger.debug("Empty SexCodeList. Adding defaults");
            sg.addSexCode(new SexCode("F","Female"));
            sg.addSexCode(new SexCode("M","Male"));
            sg.addSexCode(new SexCode("X","Non-Binary"));
        
            selectedRace.setSexGroups(sg);
            
            raceDAO.addRace(selectedRace);
        } else {
            selectedRace = raceList.get(0);            
        }
        
        raceTableView.setItems(raceList);
        
        removeRaceButton.visibleProperty().bind(Bindings.size(raceList).greaterThan(1));

        // load up the raceDetailsPane
        // Save the FXMLLoader so that we can send it notes when things change in the races box
        raceDetailsVBox.getChildren().clear();
        try {
            raceDetailsLoader = new FXMLLoader(getClass().getResource("/org/pikatimer/race/FXMLRaceDetails.fxml"));
            raceDetailsVBox.getChildren().add(raceDetailsLoader.load());
        } catch (IOException ex) {
            logger.error("Exception in raceDetails VBox initialization", ex);
        }
        
        raceDetailsController = (FXMLRaceDetailsController) raceDetailsLoader.getController();        
        raceDetailsController.selectRace(selectedRace);
        // bind the selected race to the
        //FXMLRaceDetailsController raceDetailsController = raceDetailsLoader.<FXMLRaceDetailsController>getController(); 
        //raceDetailsController.selectRace(r);

        //if there are no races selected in the race table then disable the entire right hand side
        raceDetailsVBox.disableProperty().bind(raceTableView.getSelectionModel().selectedItemProperty().isNull());
        raceTableView.getSelectionModel().getSelectedItems().addListener((ListChangeListener.Cha‌​nge<? extends Race> c) -> {            
            raceTableView.getSelectionModel().getSelectedItems().forEach( sr -> logger.trace(sr.toString()));            
            ObservableList<Race> selectedRaces = raceTableView.getSelectionModel().getSelectedItems();
            if (selectedRaces.isEmpty()) {
                logger.trace("Nothing Selected");
                raceDetailsController.selectRace(null);
            } else {
                logger.trace(selectedRaces.get(0).getRaceName());
                raceDetailsController.selectRace(selectedRaces.get(0));
            }
        });
        
        raceTableView.getSelectionModel().clearAndSelect(0);
        
        logger.debug("FXMLpikaController initialized!");
        
    }


    
    protected void setEventTitle() {
        event.setEventName(eventTitle.getText());
        updateEvent();
        Pikatimer.getPrimaryStage().setTitle("PikaTimer: " + eventTitle.getText());

    }
    
    protected void setEventDate() {
        
        if (eventDate.getValue() == null) { // blanked out
            eventDate.setValue(event.getLocalEventDate());
            return;
        }
        if (eventDate.getValue().equals(event.getLocalEventDate())) return;
        
        event.setEventDate(eventDate.getValue());
        updateEvent();

        // They may be a year older by then
        ParticipantDAO.getInstance().updateAges(eventDate.getValue());
    }


    private void updateEvent() {
        if (eDAO == null) {
            eDAO = new EventDAO();            
        }
        eDAO.updateEvent();
    }

    
    public void addTimingLocation() {
        // prompt 
        TimingLocation t = new TimingLocation();
        t.setLocationName("New Timing Location");
        
        timingLocationDAO.addTimingLocation(t);
        logger.debug("Setting the timingLocListView.edit to " + timingLocationList.size() + " " + timingLocationList.indexOf(t));
        timingLocListView.getSelectionModel().select(timingLocationList.indexOf(t));
        timingLocListView.edit(timingLocationList.indexOf(t));

        //Because we call the timingLocListView.edit, we don't want to pull back focus
        //timingLocAddButton.requestFocus();
    }

    public void removeTimingLocation() {
        
        final TimingLocation tl = timingLocListView.getSelectionModel().getSelectedItem();

        // If the location is referenced by a split, 
        // toss up a warning and leave it alone
        final StringProperty splitsUsing = new SimpleStringProperty();
        raceDAO.listRaces().forEach(r -> {
            r.getSplits().forEach(s -> {
                if (s.getTimingLocation().equals(tl)) {
                    splitsUsing.set(splitsUsing.getValueSafe() + r.getRaceName() + " " + s.getSplitName() + "\n");
                }
            });
        });
        
        if (splitsUsing.isEmpty().get()) {
            timingLocationDAO.removeTimingLocation(tl);;
            timingLocAddButton.requestFocus();
            timingLocAddButton.setDefaultButton(true);
        } else {
            Alert alert = new Alert(AlertType.INFORMATION);
            alert.setTitle("Unable to Remove Timing Location");
            alert.setHeaderText("Unable to remove the " + tl.getLocationName() + " timing location.");
            alert.setContentText("The timing location is in use by the following splits:\n" + splitsUsing.getValueSafe());
            
            alert.showAndWait();
        }
    }
    
    public void resetRaces() {
        // prompt 
        Alert alert = new Alert(Alert.AlertType.CONFIRMATION);
        alert.setTitle("Confirm Resetting All Events");
        alert.setContentText("This action cannot be undone.");
        alert.setHeaderText("This will delete all configured events!");
        //Label alertContent = new Label("This will reset the timing locations to default values.\nAll splits will be reassigned to one of the default locations.");
        //alertContent.setWrapText(true); 
        //alert.getDialogPane().setContent(alertContent);
        
        Optional<ButtonType> result = alert.showAndWait();
        if (result.get() == ButtonType.OK) {
            raceDAO.clearAll();
        } else {
            // ... user chose CANCEL or closed the dialog
        }
        
        addRaceButton.requestFocus();
        addRaceButton.setDefaultButton(true);
    }
    
    public void addRace() {
        // prompt 
        Race r = new Race();
        r.setRaceName("New Event");
        r.setRaceDistance(new BigDecimal("5.0"));        
        r.setRaceDistanceUnits(Unit.KILOMETERS);
        r.setAgeGroups(new AgeGroups());

        RaceAwards ra = new RaceAwards();
        r.setAwards(ra);
        SexGroups sg = new SexGroups();

        logger.debug("Empty SexCodeList. Adding defaults");
        sg.addSexCode(new SexCode("F","Female"));
        sg.addSexCode(new SexCode("M","Male"));
        sg.addSexCode(new SexCode("X","Non-Binary"));

        r.setSexGroups(sg);
            
 
            
        raceDAO.addRace(r);
        logger.debug("Adding a new race. New Size =" + raceList.size() + " New Race Index=" + raceList.indexOf(r));
        Platform.runLater(() -> {
            raceTableView.getSelectionModel().select(raceList.indexOf(r));
        });

        addRaceButton.setDefaultButton(false);
        
        raceDAO.updateRace(r);
        
    }

    public void copyRace(){
        final Race sourceRace = raceTableView.getSelectionModel().getSelectedItem();
        
        if (sourceRace == null) {
            return;
        }
        
        TextInputDialog dialog = new TextInputDialog("");
        dialog.setTitle("Copy Event");
        dialog.setHeaderText("Copy " + sourceRace.getRaceName() + " Event");
        dialog.setContentText("Please enter the new event name:");
        
        // No blank names please
        Button okButton = (Button) dialog.getDialogPane().lookupButton(ButtonType.OK);
        TextField inputField = dialog.getEditor();
        okButton.disableProperty().bind(inputField.textProperty().isEmpty());

        Optional<String> result = dialog.showAndWait();
        
        
        if (! result.isPresent() || result.get().isBlank()) return;
        
        
        
        Race newRace = RaceCopier.copy(sourceRace, result.get());
        
        logger.debug("Adding a new race. New Size =" + raceList.size() + " New Race Index=" + raceList.indexOf(newRace));
        Platform.runLater(() -> {
            raceTableView.getSelectionModel().select(raceList.indexOf(newRace));
        });
        
    }
    
    public void removeRace() {
        
        final Race r = raceTableView.getSelectionModel().getSelectedItem();
        
        if (r == null) {
            return;
        }

        // Do we have any runner's assigned?
        Set<Integer> waves = r.getWaves().stream().map(Wave::getID).collect(Collectors.toSet());
        long assignedRunners = ParticipantDAO.getInstance().listParticipants().stream()
                .filter(p -> p.getWaveIDs().stream().anyMatch(waves::contains)).count();
        
        String assignedTimingLocations = TimingDAO.getInstance().listTimingLocations().stream()
                .filter(l -> r.getID().equals(l.getAutoAssignRaceID()))
                .map(TimingLocation::getLocationName).collect(Collectors.joining("\n"));
        
        if (assignedRunners > 0 || !assignedTimingLocations.isEmpty()) {
            List<String> reasons = new ArrayList<>();
            if (assignedRunners > 0) {
                reasons.add("This event currently has " + assignedRunners + " assigned runner" + (assignedRunners == 1 ? "" : "s") + ".\nPlease assign them to a different event before removing.");
            }
            if (!assignedTimingLocations.isEmpty()) {
                reasons.add("The following timing locations are set to\nauto-assign runners to this event:\n\n" + assignedTimingLocations);
            }
            
            Alert alert = new Alert(AlertType.INFORMATION);
            alert.setTitle("Unable to Remove Event");
            alert.setHeaderText("Unable to remove the " + r.getRaceName() + " event.");
            alert.setContentText(String.join("\n\n", reasons));
            
            alert.showAndWait();
        } else {
            // prompt 
            List<TimeOverride> overrides = TimingDAO.getInstance().getOverridesBySplits(r.getSplits());
            Alert alert = new Alert(Alert.AlertType.CONFIRMATION);
            alert.setTitle("Confirm Event Removal");
            alert.setContentText((overrides.isEmpty() ? "" : "The time overrides for its splits (" + overrides.size() + ") will be removed as well.\n") 
                    + "This action cannot be undone!");
            alert.setHeaderText("This will remove the " + r.getRaceName() + " event");
            //Label alertContent = new Label("This will reset the timing locations to default values.\nAll splits will be reassigned to one of the default locations.");
            //alertContent.setWrapText(true); 
            //alert.getDialogPane().setContent(alertContent);

            Optional<ButtonType> result = alert.showAndWait();
            if (result.get() == ButtonType.OK) {
                ResultsDAO resultsDAO = ResultsDAO.getInstance();
                Set<String> leftovers = resultsDAO.bibsWithResults(r);
                
                raceDAO.removeRace(r);
                raceTableView.getSelectionModel().clearAndSelect(0);
                
                TimingDAO.getInstance().deleteOverrides(overrides);
                // This drops the results they had in there 
                resultsDAO.getResultsQueue().addAll(leftovers);
                
                addRaceButton.requestFocus();
                addRaceButton.setDefaultButton(false);
            }
        }
        
    }
}
