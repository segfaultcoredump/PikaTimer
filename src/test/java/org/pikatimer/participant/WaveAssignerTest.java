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
package org.pikatimer.participant;

import java.util.Arrays;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertEquals;
import org.junit.jupiter.api.Test;
import org.pikatimer.race.Race;
import org.pikatimer.race.Wave;

public class WaveAssignerTest {

    private int lastID = 0;
    private final Race marathon = new Race();
    private final Race half = new Race();
    private final Race relay = new Race();
    private final Wave marathon1 = wave(marathon);
    private final Wave marathon2 = wave(marathon);
    private final Wave half1 = wave(half);
    private final Wave half2 = wave(half);
    private final Wave relay1 = wave(relay);

    private Wave wave(Race r) {
        Wave w = new Wave(r);
        w.setID(++lastID);
        return w;
    }

    @Test
    void reassignKeepsTheOtherEvents() {
        assertEquals(List.of(relay1, half1), WaveAssigner.reassigned(List.of(marathon1, relay1), marathon, half1));
    }

    @Test
    void reassignToAnotherWaveOfTheSameEvent() {
        assertEquals(List.of(relay1, marathon2), WaveAssigner.reassigned(List.of(marathon1, relay1), marathon, marathon2));
    }

    @Test
    void reassignDoesNotPutThemIntoTwoWavesOfAnEvent() {
        assertEquals(List.of(half2), WaveAssigner.reassigned(List.of(marathon1, half1), marathon, half2));
    }

    @Test
    void reassignIgnoresWavesThatAreGone() {
        assertEquals(List.of(half1), WaveAssigner.reassigned(Arrays.asList(null, marathon1), marathon, half1));
    }

    @Test
    void autoAssignMovesSomebodyInOneEvent() {
        assertEquals(List.of(half1), WaveAssigner.autoAssigned(List.of(marathon1), half1));
    }

    @Test
    void autoAssignAddsTheEventForSomebodyInSeveral() {
        assertEquals(List.of(marathon1, relay1, half1), WaveAssigner.autoAssigned(List.of(marathon1, relay1), half1));
    }

    @Test
    void autoAssignWithoutAnEvent() {
        assertEquals(List.of(half1), WaveAssigner.autoAssigned(List.of(), half1));
    }
}
