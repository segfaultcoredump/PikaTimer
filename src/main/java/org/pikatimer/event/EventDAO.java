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
import org.pikatimer.util.HibernateUtil;
import java.time.LocalDate;
import java.util.List;
import javafx.application.Platform;
import org.hibernate.query.Query;
import org.hibernate.type.StandardBasicTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * There is only Event object, and it is a singleton. So no need for hibernate
 * except for keeping everything in sync in terms with the connections to the db
 * and such. We will use some hand tuned sql to get/set/retrieve the single line
 * from the db and use that to setup/create/rehydrate the Event object.
 */
public class EventDAO {    
    private static final Logger logger = LoggerFactory.getLogger(EventDAO.class);
    private final Event event = Event.getInstance();
    // There is only one set of these. If everybody had their own copy then the 
    // last one to save would undo what the others did. 
    private static EventOptions eventOptions;
    /**
     * SingletonHolder is loaded on the first execution of
     * Singleton.getInstance() or the first access to SingletonHolder.INSTANCE,
     * not before.
     */
    private static class SingletonHolder {

        private static final EventDAO INSTANCE = new EventDAO();
    }

    public static EventDAO getInstance() {
        return SingletonHolder.INSTANCE;
    }
    


    public void updateEvent() {
        HibernateUtil.inTransaction(s -> {
            // sql to set the name and date
            Query query = s.createNativeQuery("UPDATE EVENT set EVENT_NAME = :name, EVENT_DATE = :date WHERE ID = :id");
            query.setParameter("id", 1);
            query.setParameter("name", event.getEventName());
            query.setParameter("date", event.getLocalEventDate().toString());
            query.executeUpdate();
        });
    }

    public void createEvent() {
        logger.info("Creating a new event");
        event.setEventName("New Race");
        event.setEventDate(LocalDate.now());

        HibernateUtil.inTransaction(s -> {
            // sql to set the name and date
            Query query = s.createNativeQuery("INSERT into EVENT (ID, EVENT_NAME, EVENT_DATE) values (:id, :name, :date)");
            query.setParameter("id", 1);
            query.setParameter("name", event.getEventName());
            query.setParameter("date", event.getLocalEventDate().toString());
            query.executeUpdate();
        });
        Platform.runLater(() -> {Pikatimer.getPrimaryStage().setTitle("PikaTimer: New Race");});
    }

    public void getEvent() {
        List<Object[]> results = HibernateUtil.fromTransaction(s -> {
            Query query = s.createNativeQuery("SELECT * FROM EVENT")
                    .addScalar("ID", StandardBasicTypes.LONG)
                    .addScalar("EVENT_NAME", StandardBasicTypes.STRING)
                    .addScalar("EVENT_DATE", StandardBasicTypes.STRING);
            return query.list();
        });

        if (results.isEmpty()) {
            // nothing in the db, lets create an entry
            logger.debug("No event in DB, creating one...");
            createEvent();
        } else {
            // woot, we have data. :-) 
            for (Object[] row : results) {
                event.setEventName(row[1].toString());
                event.setEventDate(row[2].toString());
                logger.debug("Results: " + row[1].toString() + " Date:" + row[2].toString());
            }
            Platform.runLater(() -> {Pikatimer.getPrimaryStage().setTitle("PikaTimer: " + event.getEventName());});
        }
    }

    public EventOptions getEventOptions() {
        synchronized (EventDAO.class) {
            if (eventOptions != null) return eventOptions;
            
            List<EventOptions> list = HibernateUtil.fromTransaction(s -> s.createQuery("from EventOptions", EventOptions.class).list());

            // if we don't have any, create one and save it
            if (list.isEmpty()) {
                EventOptions eo = new EventOptions();
                eo.setEventID(1);
                saveEventOptions(eo);
                eventOptions = eo;
            } else {
                eventOptions = list.get(0);
            }
            return eventOptions;
        }
    }

    public void saveEventOptions(EventOptions e) {
        HibernateUtil.inTransaction(s -> s.saveOrUpdate(e));
    }

}
