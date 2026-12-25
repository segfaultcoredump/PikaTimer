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

import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertSame;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pikatimer.participant.ParticipantImportSettings.ImportTarget;
import org.pikatimer.participant.ParticipantImportWizard.ColumnMapping;

public class ParticipantImportWizardTest {

    /** We export it as "Race", and the UI calls it "Event" */
    @ParameterizedTest
    @ValueSource(strings = {"Race", "RACE", "Event", "Race Name", "event_name", "Distance", "Course", "Race Entered", "Event Entered"})
    void eventColumn(String header) {
        ColumnMapping column = new ColumnMapping(0, header, "5K");
        autoMatch(column, new ColumnMapping(1, "Wave", "1"));
        assertSame(ImportTarget.RACE, column.target.get());
    }

    private static void autoMatch(ColumnMapping... columns) {
        ParticipantImportWizard.autoMatch(new ArrayList<>(List.of(columns)), List.of(ImportTarget.IGNORE, ImportTarget.RACE, ImportTarget.WAVE));
    }
}
