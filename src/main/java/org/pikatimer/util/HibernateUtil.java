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
package org.pikatimer.util;

import org.pikatimer.Pikatimer;
import org.pikatimer.event.EventOptions;
import org.pikatimer.participant.CustomAttribute;
import org.pikatimer.participant.Participant;
import org.pikatimer.participant.rsu.RSUConfig;
import org.pikatimer.race.AgeGroupIncrement;
import org.pikatimer.race.AgeGroups;
import org.pikatimer.race.AwardCategory;
import org.pikatimer.race.AwardDepth;
import org.pikatimer.race.AwardFilter;
import org.pikatimer.race.CourseRecord;
import org.pikatimer.race.Race;
import org.pikatimer.race.RaceAwards;
import org.pikatimer.race.SexCode;
import org.pikatimer.race.SexGroups;
import org.pikatimer.race.Wave;
import org.pikatimer.results.ReportDestination;
import org.pikatimer.results.RaceOutputTarget;
import org.pikatimer.results.RaceReport;
import org.pikatimer.results.Result;
import org.pikatimer.timing.Bib2ChipMap;
import org.pikatimer.timing.CookedTimeData;
import org.pikatimer.timing.RawTimeData;
import org.pikatimer.timing.Segment;
import org.pikatimer.timing.Split;
import org.pikatimer.timing.TimeOverride;
import org.pikatimer.timing.TimingLocation;
import org.pikatimer.timing.TimingLocationInput;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import org.hibernate.FlushMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.cfg.Configuration;
import org.hibernate.query.Query;
import org.hibernate.service.ServiceRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;



/**
 * Hibernate Utility class with a convenient method to get Session Factory
 * object.
 *
 * @author jcgarner
 */
public class HibernateUtil {

    private static final Logger logger = LoggerFactory.getLogger(HibernateUtil.class);
    private static SessionFactory sessionFactory;
    private static ServiceRegistry serviceRegistry;
    
    
    // How many in a row have to fail before saveBatch stops trying
    private static final int GIVE_UP_AFTER = 20;
    
    // synchronized: several DAOs ask for the factory from different threads
    // at startup and we only ever want one factory / connection pool.
    public static synchronized SessionFactory getSessionFactory() {
        if (sessionFactory == null) {
            // loads configuration and mappings
            Configuration configuration = getConfiguration();
            serviceRegistry
                = new StandardServiceRegistryBuilder()
                    .applySettings(configuration.getProperties()).build();
             
            // builds a session factory from the service registry
            sessionFactory = configuration.buildSessionFactory(serviceRegistry);           
        }
         
        return sessionFactory;
    }
    
    /**
     * Do some work in a transaction. If it fails it is rolled back, so that the 
     * next one on this thread starts clean, and the exception is passed on. 
     * Joins the current transaction if there is one. 
     */
    public static void inTransaction(Consumer<Session> work) {
        fromTransaction(s -> {
            work.accept(s);
            return null;
        });
    }
    
    /** Same as inTransaction for work that returns something */
    public static <T> T fromTransaction(Function<Session,T> work) {
        Session s = getSessionFactory().getCurrentSession();
        if (s.getTransaction().isActive()) return work.apply(s);
        
        s.beginTransaction();
        try {
            T result = work.apply(s);
            s.getTransaction().commit();
            return result;
        } catch (RuntimeException | Error e) {
            rollback(s);
            throw e;
        }
    }
    
    /** Work through a lot of entities without piling them all up in the session */
    public static <T> void forEach(Session s, Collection<T> items, Consumer<T> work) {
        int count = 0;
        for (T item: items) {
            work.accept(item);
            if (++count % 100 == 0) {
                //flush a batch of updates and release memory:
                s.flush();
                s.clear();
            }
        }
    }
    
    /**
     * Save (or delete) a batch in a single transaction. If one of them is bad 
     * then they all get rolled back, so try them again one at a time in order
     * to only lose that one. 
     * 
     * @param isNew does it get its ID from this save?
     * @param reset make it new again. A rollback does not take the ID back. 
     * @return the ones that could not be saved, so that they can be tried again later
     */
    public static <T> List<T> saveBatch(Collection<T> items, BiConsumer<Session,T> save, Predicate<T> isNew, Consumer<T> reset) {
        if (items.isEmpty()) return List.of();
        
        List<T> added = items.stream().filter(isNew).toList();
        try {
            inTransaction(s -> forEach(s, items, item -> save.accept(s, item)));
            return List.of();
        } catch (Exception e) {
            logger.error("Unable to save a batch of {}, trying them one at a time", items.size(), e);
            added.forEach(reset);
        }
        
        List<T> untried = new ArrayList<>();
        List<T> failed = new ArrayList<>();
        int inARow = 0;
        for (T item: items) {
            if (inARow >= GIVE_UP_AFTER) {
                // It isn't them. Disk full? 
                untried.add(item);
                continue;
            }
            boolean wasNew = isNew.test(item);
            try {
                inTransaction(s -> save.accept(s, item));
                inARow = 0;
            } catch (Exception e) {
                logger.error("Unable to save {}", item, e);
                if (wasNew) reset.accept(item);
                failed.add(item);
                inARow++;
            }
        }
        untried.addAll(failed);
        return untried;
    }
    
    private static void rollback(Session s) {
        try {
            s.getTransaction().rollback();
        } catch (Exception e) {
            logger.debug("Rollback failed", e);
        }
    }
    
    /**
     * Bulk-load entities that will be used detached. The session is read-only
     * with manual flushing, so Hibernate keeps no snapshot of the loaded state
     * and does not dirty-check every entity when the transaction commits.
     */
    public static <T> List<T> loadReadOnly(String hql) {
        return loadReadOnly(hql, Map.of());
    }
    
    public static <T> List<T> loadReadOnly(String hql, Map<String,Object> params) {
        List<T> list = new ArrayList<>();
        Session s = getSessionFactory().getCurrentSession();
        s.beginTransaction();
        try {
            s.setDefaultReadOnly(true);
            s.setHibernateFlushMode(FlushMode.MANUAL);
            Query<T> query = s.createQuery(hql);
            params.forEach(query::setParameter);
            list = query.list();
            s.getTransaction().commit();
        } catch (Exception e) {
            logger.error("Unable to load \"{}\"", hql, e);
            rollback(s);
        }
        return list;
    }
    
    public void close() throws Exception{
        if (sessionFactory != null) {
            sessionFactory.close();
        }
        if(serviceRegistry!= null) {
            StandardServiceRegistryBuilder.destroy(serviceRegistry);
        }
}
    
    private static Configuration getConfiguration() {
        Configuration cfg = new Configuration();
        //cfg.addAnnotatedClass(Event.class );
        cfg.addAnnotatedClass(Participant.class);
        cfg.addAnnotatedClass(Race.class);
        cfg.addAnnotatedClass(RaceAwards.class);
        cfg.addAnnotatedClass(AwardCategory.class);
        cfg.addAnnotatedClass(AwardDepth.class);
        cfg.addAnnotatedClass(AwardFilter.class);
        cfg.addAnnotatedClass(AgeGroups.class);
        cfg.addAnnotatedClass(AgeGroupIncrement.class);
        cfg.addAnnotatedClass(Split.class);
        cfg.addAnnotatedClass(Segment.class);
        cfg.addAnnotatedClass(TimingLocation.class);
        cfg.addAnnotatedClass(TimingLocationInput.class);
        cfg.addAnnotatedClass(Wave.class);
        cfg.addAnnotatedClass(RawTimeData.class);
        cfg.addAnnotatedClass(CookedTimeData.class);
        cfg.addAnnotatedClass(Bib2ChipMap.class);
        cfg.addAnnotatedClass(Result.class);
        cfg.addAnnotatedClass(TimeOverride.class);
        cfg.addAnnotatedClass(ReportDestination.class);
        cfg.addAnnotatedClass(RaceReport.class);
        cfg.addAnnotatedClass(RaceOutputTarget.class);
        cfg.addAnnotatedClass(EventOptions.class);
        cfg.addAnnotatedClass(CustomAttribute.class);
        cfg.addAnnotatedClass(CourseRecord.class);
        cfg.addAnnotatedClass(SexGroups.class);
        cfg.addAnnotatedClass(SexCode.class);
        cfg.addAnnotatedClass(RSUConfig.class);
        
        cfg.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
        cfg.setProperty("hibernate.connection.url",Pikatimer.getJDBCUrl());
        cfg.setProperty("hibernate.connection.username", "sa");
        cfg.setProperty("hibernate.connection.password", "");
        cfg.setProperty("hibernate.show_sql", "false");
        cfg.setProperty("hibernate.jdbc.batch_size","100"); 
        
        cfg.setProperty("hibernate.enable_lazy_load_no_trans", "true");
        cfg.setProperty("hibernate.current_session_context_class", "thread");
        
        cfg.setProperty("hibernate.c3p0.max_size", "4");
        cfg.setProperty("hibernate.c3p0.min_size", "1");
        cfg.setProperty("hibernate.c3p0.timeout", "5000");
        cfg.setProperty("hibernate.c3p0.max_statements", "100");
        cfg.setProperty("hibernate.c3p0.idle_test_period", "300");
        cfg.setProperty("hibernate.c3p0.acquire_increment", "1");
        
//        cfg.setProperty("hibernate.globally_quoted_identifiers", "true");
        
        return cfg;
    } 
    
}
