/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.disk.format;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class IndexComponentTypeTest
{
    @BeforeClass
    public static void initialise() throws Throwable
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void allComponentsRoundTripThroughRepresentation()
    {
        Set<String> representations = new HashSet<>();
        for (IndexComponentType component : IndexComponentType.values())
        {
            assertSame(component, IndexComponentType.fromRepresentation(component.representation));
            // representations must be unique, they are used in on-disk file names
            assertTrue("Duplicate representation " + component.representation, representations.add(component.representation));
        }
    }

    @Test
    public void newParityComponentsRoundTrip()
    {
        assertEquals("ColumnValues", IndexComponentType.COLUMN_VALUES.representation);
        assertEquals("Positions", IndexComponentType.POSITIONS.representation);

        assertSame(IndexComponentType.COLUMN_VALUES, IndexComponentType.fromRepresentation("ColumnValues"));
        assertSame(IndexComponentType.POSITIONS, IndexComponentType.fromRepresentation("Positions"));
    }

    @Test
    public void unknownRepresentationReturnsNull()
    {
        assertNull(IndexComponentType.fromRepresentation("NotAComponent"));
    }

    @Test
    public void newParityComponentsFormatInFileNames()
    {
        // the new components must be usable in (and parseable from) GA file names
        for (IndexComponentType component : new IndexComponentType[]{ IndexComponentType.COLUMN_VALUES, IndexComponentType.POSITIONS })
        {
            String fileName = Version.GA.fileNameFormatter().format(component, "myIndex", 1);
            assertEquals("SAI+ga+1+myIndex+" + component.representation + ".db", fileName);

            Optional<Version.ParsedFileName> parsed = Version.tryParseFileName(fileName);
            assertThat(parsed).isPresent();
            assertEquals(Version.GA, parsed.get().buildId.version());
            assertEquals(1, parsed.get().buildId.generation());
            assertEquals(component, parsed.get().component);
            assertEquals("myIndex", parsed.get().indexName);
        }
    }
}
