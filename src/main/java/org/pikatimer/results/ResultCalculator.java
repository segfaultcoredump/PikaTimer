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
package org.pikatimer.results;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;
import org.pikatimer.util.DurationFormatter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Matches a runner's reads to the splits of one event. 
 * 
 * There is no database or UI access in here, so that the rules can be tested 
 * on their own. All times are offsets from midnight on the event date and can 
 * be well past 24 hours. 
 */
public class ResultCalculator {
    private static final Logger logger = LoggerFactory.getLogger(ResultCalculator.class);
    
    /** Bump this when a change in here (or in ResultScorer) can alter existing results */
    public static final int SCORING_VERSION = 1;
    
    /** 
     * How long after the last wave a new read at the start replaces the previous 
     * one when nothing else on the course uses the start location. It is the last
     * wave and not their own since a runner can go off with a later one. 
     */
    static final Duration START_WINDOW = Duration.ofHours(1);
    
    /** 
     * How long after the gun a read counts as a start if the location is used 
     * again (single start / finish mat, laps) and there is no max start set. 
     */
    public static final Duration DEFAULT_MAX_START = Duration.ofMinutes(10);
    
    /** Minimum time between splits if the split does not have one */
    static final Duration DEFAULT_MIN_TIME = Duration.ofMinutes(5);
    
    /** Reads up to this long before the event's first wave count as being at the start */
    static final Duration STARTED_CUTOFF = Duration.ofMinutes(10);

    /** One read */
    public record Read(Duration time, Integer locationID) {}

    /** The parts of a Split that matter here. The position starts at 1. */
    public record SplitPoint(Integer id, int position, Integer locationID, Duration minTime) {}

    /**
     * @param waveStart the start of the wave the runner is assigned to
     * @param eventWaveStarts the start of every wave in the event
     * @param maxStart how long after a wave start a read can be a start, null or zero for the default
     * @param splits in course order, start and finish included
     * @param reads sorted by time
     * @param backupReads sorted by time
     * @param overrides split ID to time of day, or the negated time since the start for a relative one
     */
    public record Input(String bib, Duration waveStart, List<Duration> eventWaveStarts, Duration maxStart,
            List<SplitPoint> splits, List<Read> reads, List<Read> backupReads, Map<Integer,Duration> overrides) {}

    /** The times that a runner ends up with. Missing times are zero. */
    public static class Times {
        private Duration start = Duration.ZERO;
        private Duration waveStart = Duration.ZERO;
        private Duration finish = Duration.ZERO;
        private final Map<Integer,Duration> splits = new HashMap<>();
        private boolean seen = false;

        /** The chip start, or the wave start if there is no chip start */
        public Duration getStartDuration() { return start; }
        public Duration getWaveStartDuration() { return waveStart; }
        public Duration getFinishDuration() { return finish; }
        
        /** 
         * Split position to time. The intermediate splits are 2 to N-1. The key
         * 0 is the last time they were seen at the start, before or after the gun.
         */
        public Map<Integer,Duration> getSplitMap() { return splits; }
        public Duration getSplitTime(Integer position) { return splits.getOrDefault(position, Duration.ZERO); }
        
        /** False if there is no sign that they took part, so there is no result */
        public boolean isSeen() { return seen; }
        
        private void setSplitTime(int position, Duration d) {
            if (d == null || d.isZero()) splits.remove(position);
            else splits.put(position, d);
        }
    }
    
    public static Times calculate(Input in) {
        return new ResultCalculator(in).calculate();
    }
    
    /**
     * Did they go off before their assigned wave? Starting late with another 
     * wave is fine, but the times of an early starter are measured from a gun
     * that had not gone off yet.  
     * 
     * @return how early as a negative duration, or empty if they did not
     */
    public static Optional<Duration> earlyStart(Input in) {
        if (in.splits().isEmpty()) return Optional.empty();
        return new ResultCalculator(in).earlyStart();
    }
    
    private final Input in;
    private final SplitPoint[] splits;
    private final Duration firstWaveStart;
    private final Duration startWindowEnd;
    // The start location shows up again as a later split or the finish
    private final boolean sharedStart;
    private final Times r = new Times();
    // Did we get the start from a read, or are we falling back to the gun?
    private boolean startRead = false;
    
    private ResultCalculator(Input in) {
        this.in = in;
        splits = in.splits().toArray(new SplitPoint[0]);
        firstWaveStart = in.eventWaveStarts().stream().min(Comparator.naturalOrder())
                .filter(w -> w.compareTo(in.waveStart()) < 0).orElse(in.waveStart());
        startWindowEnd = in.eventWaveStarts().stream().max(Comparator.naturalOrder())
                .filter(w -> w.compareTo(in.waveStart()) > 0).orElse(in.waveStart()).plus(START_WINDOW);
        sharedStart = in.splits().stream().skip(1).anyMatch(s -> Objects.equals(s.locationID(), splits[0].locationID()));
    }
    
    private Times calculate() {
        r.start = in.waveStart();
        r.waveStart = in.waveStart();
        
        Duration cutoff = firstWaveStart.minus(STARTED_CUTOFF);
        r.seen = in.splits().stream().anyMatch(s -> in.overrides().containsKey(s.id()))
                || in.reads().stream().anyMatch(c -> isOnCourse(c) && c.time().compareTo(cutoff) >= 0)
                || in.backupReads().stream().anyMatch(c -> isOnCourse(c) && c.time().compareTo(cutoff) >= 0);
        if (!r.seen) return r;
        
        Duration startOverride = in.overrides().get(splits[0].id());
        // The gun that the reads are compared to
        Duration gun = in.waveStart();
        // Ignore everything until then, they are still hanging around the start
        Duration ignoreUntil = Duration.ZERO;
        int splitIndex = 0;
        
        if (startOverride != null) {
            gun = startOverride.isNegative() ? in.waveStart().plus(startOverride.negated()) : startOverride;
            r.start = gun;
            r.waveStart = gun;
            r.setSplitTime(0, gun);
            splitIndex = 1;
            if (sharedStart) ignoreUntil = gun.plus(minTime(1));
        } else if (sharedStart) {
            settleSharedStart();
            splitIndex = 1;
            ignoreUntil = r.start.plus(minTime(1));
        }
        
        matchReads(gun, splitIndex, ignoreUntil);
        
        if (startOverride == null && !startRead) findBackupStart();
        applyOverrides();
        fillFromBackup();
        
        logger.debug("ResultCalculator: Final times for bib {}: {} -> {}", in.bib(), r.start, r.finish);
        return r;
    }
    
    /**
     * Pick the start if the runner comes across the start location again later 
     * on. Only a read that is close enough to a wave start can be a start,
     * everything else is a lap or the finish. 
     */
    private void settleSharedStart() {
        in.reads().stream().filter(c -> isAtStart(c) && c.time().compareTo(in.waveStart()) < 0)
                .forEach(c -> r.setSplitTime(0, c.time()));
        
        Duration windowEnd = in.waveStart().plus(maxStart());
        Duration start = startBetween(in.reads(), windowEnd);
        if (start == null) start = startBetween(in.backupReads(), windowEnd);
        // Not with their own wave. Did they go with a later one? 
        if (start == null) start = startWithLaterWave(in.reads());
        if (start == null) start = startWithLaterWave(in.backupReads());
        
        if (start != null) setStart(start);
    }
    
    /** The last read of the first visit to the start between the gun and the end of the window */
    private Duration startBetween(List<Read> reads, Duration windowEnd) {
        Duration start = null;
        Duration end = windowEnd;
        for (Read c : reads) {
            if (!isOnCourse(c) || c.time().compareTo(in.waveStart()) < 0) continue;
            if (!isAtStart(c) || c.time().compareTo(end) > 0) break;
            if (start == null && sharedStart && hasMinTime(1)) {
                // Any later than this and it would be the next split
                Duration nextSplit = c.time().plus(splits[1].minTime());
                if (nextSplit.compareTo(end) < 0) end = nextSplit.minusNanos(1);
            }
            start = c.time();
        }
        return start;
    }
    
    /**
     * A runner is allowed to go off with a later wave. Their first read then is
     * in that wave's window, or they were waiting next to the mat for the gun. 
     */
    private Duration startWithLaterWave(List<Read> reads) {
        Duration start = null;
        Duration previous = null;
        for (Read c : reads) {
            if (!isOnCourse(c) || c.time().compareTo(in.waveStart()) < 0) continue;
            if (!isAtStart(c)) break;
            if (previous != null && c.time().minus(previous).compareTo(minTime(1)) >= 0) break; // they left and came back
            if (in.eventWaveStarts().stream().anyMatch(w -> w.compareTo(in.waveStart()) > 0 
                    && c.time().compareTo(w) >= 0 && c.time().compareTo(w.plus(maxStart())) <= 0)) start = c.time();
            previous = c.time();
        }
        return start;
    }
    
    /** Walk the primary reads and the splits together */
    private void matchReads(Duration gun, int splitIndex, Duration ignoreUntil) {
        Duration[] overrides = new Duration[splits.length];
        for (int o = 0; o < splits.length; o++) overrides[o] = in.overrides().get(splits[o].id());
        
        Iterator<Read> times = in.reads().stream().filter(c -> c.time().compareTo(ignoreUntil) >= 0).iterator();
        Read ctd = next(times);
        
        while (ctd != null) {
            logger.trace("ResultCalculator: Looking at: {} {} for split {}", in.bib(), ctd, splitIndex);
            
            // Once past the start we know what the relative overrides are relative to
            if (splitIndex > 0) {
                for (int o = 1; o < splits.length; o++) {
                    if (overrides[o] != null && overrides[o].isNegative()) overrides[o] = r.start.plus(overrides[o].negated());
                }
            }

            // is there an override time for a future split that is before 
            // the time in the ctd? If so, advance to the split after that 
            // and consume the times
            for (int ot = splitIndex; ot < splits.length && ctd != null; ot++) {
                if (overrides[ot] != null && !overrides[ot].isNegative() && overrides[ot].minus(minTime(ot)).compareTo(ctd.time()) < 0) {
                    r.setSplitTime(ot + 1, overrides[ot]);
                    // now consume the rest of the hits at this split until we 
                    // hit the max time for this split
                    ctd = skipTo(times, next(times), overrides[ot].plus(minTime(ot + 1)));
                    splitIndex = ot + 1;
                }
            }
            
            if (ctd == null || splitIndex >= splits.length) break; // we ate all of the cooked times
            
            if (overrides[splitIndex] != null) {
                r.setSplitTime(splitIndex + 1, overrides[splitIndex]);
                ctd = skipTo(times, ctd, overrides[splitIndex].plus(minTime(splitIndex + 1)));
                splitIndex++; 
            } else if (ctd.time().compareTo(gun) < 0) {
                // This will eat all times before the start time.
                while (ctd != null && ctd.time().compareTo(gun) < 0) {
                    if (splitIndex == 0 && isAtStart(ctd)) r.setSplitTime(0, ctd.time());
                    ctd = next(times);
                }
                // We don't really have a start time, so eat any times toward 
                // the next split that are under the minimum time to that split 
                if (ctd != null && splitIndex == 0 && !isAtStart(ctd)) ctd = skipTo(times, ctd, gun.plus(minTime(1)));
            } else if (splitIndex == 0 && isAtStart(ctd)) {
                if (startRead && ctd.time().compareTo(startWindowEnd) >= 0) {
                    // Way too late to be a better start time, they are just passing by
                    splitIndex = 1;
                    continue;
                }
                // The first one is always good, no matter how late. After that  
                // take the last one until the window closes or they show up elsewhere.
                do {
                    setStart(ctd.time());
                    ctd = next(times);
                } while (ctd != null && isAtStart(ctd) && ctd.time().compareTo(startWindowEnd) < 0);
                ctd = skipTo(times, ctd, r.start.plus(minTime(1)));
            } else if (splitIndex == 0 && !startRead && isBeforeRealStart(ctd, gun)) {
                ctd = next(times);
            } else if (Objects.equals(ctd.locationID(), splits[splitIndex].locationID())) {
                if (splitIndex == splits.length - 1) {
                    r.finish = ctd.time();
                    break; // we are done!
                }
                r.setSplitTime(splitIndex + 1, ctd.time());
                splitIndex++;
                ctd = skipTo(times, next(times), ctd.time().plus(minTime(splitIndex)));
            } else { 
                // walk the splits until we get a match
                int match = splitIndex;
                while (match < splits.length && !Objects.equals(ctd.locationID(), splits[match].locationID())) match++;
                
                if (match < splits.length) {
                    splitIndex = match;
                } else {
                    // This location is never used again. Odds are they just sat 
                    // around there too long, so skip all of it.
                    Integer location = ctd.locationID();
                    do { 
                        ctd = next(times);
                    } while (ctd != null && Objects.equals(location, ctd.locationID()));
                }
            }
        }
    }
    
    /** 
     * Too soon after the gun to be out on the course, and then they show up at  
     * the start. If they don't then this may be all we have, so it counts. 
     */
    private boolean isBeforeRealStart(Read read, Duration gun) {
        Duration tooSoon = gun.plus(minTime(1));
        if (isAtStart(read) || read.time().compareTo(tooSoon) >= 0) return false;
        return Stream.concat(in.reads().stream(), in.backupReads().stream())
                .filter(c -> isOnCourse(c) && c.time().compareTo(read.time()) > 0)
                .filter(c -> isAtStart(c) || c.time().compareTo(tooSoon) >= 0)
                .min(Comparator.comparing(Read::time))
                .filter(c -> isAtStart(c) && c.time().compareTo(startWindowEnd) < 0).isPresent();
    }
    
    /** Only for a start location that is not used again, settleSharedStart() takes care of the others */
    private void findBackupStart() {
        if (sharedStart) return;
        
        // They have to be gone in time to make it to wherever we saw them first 
        Duration latest = null;
        for (int i = 1; i < splits.length && latest == null; i++) {
            Duration known = time(i);
            Duration override = in.overrides().get(splits[i].id());
            if (override != null && !override.isNegative()) known = override;
            if (known != null) latest = hasMinTime(i) ? known.minus(splits[i].minTime()) : known;
        }
        final Duration limit = latest;
        List<Read> candidates = in.backupReads().stream().filter(c -> limit == null || c.time().compareTo(limit) < 0).toList();
        
        Duration start = startBetween(candidates, startWindowEnd);
        // Same as with the primary reads: The first one is good no matter how late
        if (start == null) start = candidates.stream().filter(c -> isOnCourse(c) && c.time().compareTo(in.waveStart()) >= 0)
                .findFirst().filter(this::isAtStart).map(Read::time).orElse(null);
        if (start != null) setStart(start);
    }
    
    private void applyOverrides() {
        for (int o = 1; o < splits.length; o++) {
            Duration override = in.overrides().get(splits[o].id());
            if (override == null) continue;
            if (override.isNegative()) override = r.start.plus(override.negated());
            if (o == splits.length - 1) {
                r.finish = override;
                r.splits.remove(o + 1);
            } else {
                r.setSplitTime(o + 1, override);
            }
        }
    }
    
    /** Use the first backup read that fits between the times we have for the splits around it */
    private void fillFromBackup() {
        for (int i = 1; i < splits.length; i++) {
            if (time(i) != null) continue;
            
            int before = i - 1;
            while (time(before) == null) before--;
            int after = i + 1;
            while (after < splits.length && time(after) == null) after++;
            
            Duration previousTime = time(before);
            Duration earliest = previousTime.plus(gap(before, i));
            Duration nextTime = after < splits.length ? time(after) : null;
            Duration latest = nextTime != null ? nextTime.minus(gap(i, after)) : null;
            
            for (Read c : in.backupReads()) {
                if (!Objects.equals(c.locationID(), splits[i].locationID())) continue;
                if (c.time().compareTo(previousTime) <= 0 || c.time().compareTo(earliest) < 0) continue;
                if (nextTime != null && (c.time().compareTo(nextTime) >= 0 || c.time().compareTo(latest) > 0)) break;
                
                logger.debug("ResultCalculator: Backup time for bib {} at split {}: {}", in.bib(), i + 1, c.time());
                if (i == splits.length - 1) r.finish = c.time();
                else r.setSplitTime(i + 1, c.time());
                break;
            }
        }
    }
    
    private Optional<Duration> earlyStart() {
        // If they entered a start time then they know about it
        if (in.overrides().containsKey(splits[0].id())) return Optional.empty();
        
        List<Read> reads = new ArrayList<>(in.reads());
        reads.addAll(in.backupReads());
        reads.removeIf(c -> !isOnCourse(c) || c.time().compareTo(firstWaveStart.minus(STARTED_CUTOFF)) < 0);
        reads.sort(Comparator.comparing(Read::time));
        
        List<Duration> before = reads.stream().filter(c -> isAtStart(c) && c.time().compareTo(in.waveStart()) < 0).map(Read::time).toList();
        Optional<Duration> after = reads.stream().filter(c -> isAtStart(c) && c.time().compareTo(in.waveStart()) >= 0).map(Read::time).findFirst();
        // Seen out on the course before their own wave was off
        Optional<Duration> onCourse = reads.stream()
                .filter(c -> !isAtStart(c) && c.time().compareTo(firstWaveStart) >= 0 && c.time().compareTo(in.waveStart()) < 0)
                .map(Read::time).findFirst();
        
        Duration early = null;
        if (!sharedStart) {
            if (after.isPresent()) return Optional.empty(); 
            if (!before.isEmpty()) early = before.getLast();
        } else {
            // The start is the end of their first visit after a wave went off. 
            // The visits after that are laps or the finish. 
            Duration visit = null;
            for (Duration d : before) {
                if (d.compareTo(firstWaveStart) < 0) continue;
                if (visit != null && d.minus(visit).compareTo(minTime(1)) >= 0) break;
                visit = d;
            }
            if (after.isEmpty()) {
                if (visit != null) early = visit;
                else if (!before.isEmpty()) early = before.getLast();
            } else if (visit != null && after.get().minus(before.getLast()).compareTo(minTime(1)) >= 0) {
                // Were they back for another lap? 
                early = visit;
            }
        }
        if (early == null) early = onCourse.orElse(null);
        
        return Optional.ofNullable(early).map(e -> e.minus(in.waveStart()));
    }
    
    private void setStart(Duration d) {
        r.start = d;
        r.setSplitTime(0, d);
        startRead = true;
    }
    
    /** The time we have for a split (0 = start), or null if there isn't one */
    private Duration time(int index) {
        if (index == 0) return r.start;
        Duration d = index == splits.length - 1 ? r.finish : r.getSplitTime(index + 1);
        return d.isZero() ? null : d;
    }
    
    private boolean isAtStart(Read c) {
        return Objects.equals(c.locationID(), splits[0].locationID());
    }
    
    private boolean isOnCourse(Read c) {
        return in.splits().stream().anyMatch(s -> Objects.equals(s.locationID(), c.locationID()));
    }
    
    private Duration maxStart() {
        return in.maxStart() == null || in.maxStart().isZero() ? DEFAULT_MAX_START : in.maxStart();
    }
    
    private boolean hasMinTime(int index) {
        return index < splits.length && splits[index].minTime() != null && !splits[index].minTime().isZero();
    }
    
    /** The minimum time from the previous split to this one */
    private Duration minTime(int index) {
        return hasMinTime(index) ? splits[index].minTime() : DEFAULT_MIN_TIME;
    }
    
    /** 
     * How far apart a backup read has to be from the split on either side. A read 
     * at a different location speaks for itself unless there is a limit set.
     */
    private Duration gap(int from, int to) {
        if (hasMinTime(to)) return splits[to].minTime();
        return Objects.equals(splits[from].locationID(), splits[to].locationID()) ? DEFAULT_MIN_TIME : Duration.ZERO;
    }
    
    private static Read next(Iterator<Read> times) {
        return times.hasNext() ? times.next() : null;
    }
    
    /** The first read that is not before the time */
    private static Read skipTo(Iterator<Read> times, Read c, Duration time) {
        while (c != null && c.time().compareTo(time) < 0) {
            logger.trace("  Tossing {}: less than {}", c, DurationFormatter.durationToString(time));
            c = next(times);
        }
        return c;
    }
}
