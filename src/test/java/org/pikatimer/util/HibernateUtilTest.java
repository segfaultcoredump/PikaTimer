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
package org.pikatimer.util;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import org.flywaydb.core.Flyway;
import org.hibernate.Session;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pikatimer.Pikatimer;
import org.pikatimer.results.Result;

/** Runs against a real event file in the temp directory */
public class HibernateUtilTest {

    @BeforeAll
    static void createEvent() throws Exception {
        openTestEvent();
    }

    /** There can only be one event open at a time, so all of the tests share it */
    public static synchronized void openTestEvent() throws Exception {
        if (Pikatimer.getJDBCUrl() != null) return;
        Path dir = Files.createTempDirectory("pikatimer-test");
        String url = "jdbc:h2:" + dir.resolve("event") + ";TRACE_LEVEL_FILE=0";
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try (var files = Files.walk(dir)) {
                files.sorted(java.util.Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
            } catch (Exception e) {
                // It is in the temp directory anyway
            }
        }));
        Flyway.configure().dataSource(url, "sa", null).load().migrate();
        Pikatimer.setJdbcUrl(url);
    }

    @BeforeEach
    void clean() {
        sql("alter table results drop constraint if exists no_bad_bib");
        sql("delete from split_results");
        sql("delete from results");
    }

    private static void sql(String sql) {
        HibernateUtil.inTransaction(s -> s.createNativeMutationQuery(sql).executeUpdate());
    }

    private static Result result(String bib) {
        Result r = new Result();
        r.setBib(bib);
        r.setRaceID(1);
        r.setStartDuration(Duration.ofHours(7));
        r.setSplitTime(2, Duration.ofHours(8));
        r.setFinishDuration(Duration.ofHours(9));
        return r;
    }

    private static List<Result> save(List<Result> results) {
        return HibernateUtil.saveBatch(results, (s, r) -> s.saveOrUpdate(r), r -> r.getID() == null, r -> {
            r.setID(null);
            r.setSplitMap(new HashMap<>(r.getSplitMap()));
        });
    }

    private static List<String> storedBibs() {
        return HibernateUtil.fromTransaction(s -> s.createQuery("from Result order by bib", Result.class).list())
                .stream().map(r -> r.getBib() + " " + r.getSplitMap().size()).toList();
    }

    @Test
    void aFailedTransactionIsRolledBack() {
        assertThrows(IllegalStateException.class, () -> HibernateUtil.inTransaction(s -> {
            s.save(result("1"));
            s.flush();
            throw new IllegalStateException("oops");
        }));
        assertEquals(List.of(), storedBibs());
        
        // This used to fail with "Transaction already active"
        HibernateUtil.inTransaction(s -> s.save(result("2")));
        assertEquals(List.of("2 1"), storedBibs());
    }

    @Test
    void joinsTheCurrentTransaction() {
        assertThrows(IllegalStateException.class, () -> HibernateUtil.inTransaction((Session s) -> {
            HibernateUtil.inTransaction(s2 -> s2.save(result("1")));
            throw new IllegalStateException("oops");
        }));
        assertEquals(List.of(), storedBibs());
    }

    @Test
    void oneBadRowDoesNotTakeTheOthersWithIt() {
        sql("alter table results add constraint no_bad_bib check (bib <> 'BAD')");
        Result existing = result("0");
        assertTrue(save(List.of(existing)).isEmpty());
        Integer id = existing.getID();
        existing.setSplitTime(3, Duration.ofHours(8).plusMinutes(30));

        Result bad = result("BAD");
        List<Result> failed = save(List.of(existing, result("1"), bad, result("2")));
        assertEquals(1, failed.size());
        assertNull(bad.getID(), "still new");
        assertEquals(id, existing.getID());
        assertEquals(List.of("0 2", "1 1", "2 1"), storedBibs());

        // The next batch works, and once the problem is gone so does the bad one
        assertTrue(save(List.of(result("3"))).isEmpty());
        assertEquals(1, save(failed).size());
        sql("alter table results drop constraint no_bad_bib");
        assertTrue(save(failed).isEmpty());
        assertNotNull(bad.getID());
        assertEquals(List.of("0 2", "1 1", "2 1", "3 1", "BAD 1"), storedBibs());
    }

    @Test
    void largeBatch() {
        List<Result> results = new ArrayList<>();
        for (int i = 0; i < 350; i++) results.add(result("" + i));
        assertTrue(save(results).isEmpty());
        assertEquals(350, storedBibs().size());
    }

    @Test
    void nothingWorks() {
        sql("alter table results add constraint no_bad_bib check (bib <> 'BAD')");
        List<Result> results = new ArrayList<>();
        for (int i = 0; i < 30; i++) results.add(result("BAD"));
        Result good = result("good");
        results.add(good);
        List<Result> failed = save(results);
        assertEquals(31, failed.size(), "gave up on it");
        assertFalse(failed.subList(0, 11).stream().noneMatch(r -> r == good), "but the untried ones go first the next time");
        assertEquals(30, save(failed).size());
        assertEquals(List.of("good 1"), storedBibs());
    }
}
