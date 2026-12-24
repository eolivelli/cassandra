/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.json.space;

import com.google.common.annotations.VisibleForTesting;

import static org.github.jamm.MemoryMeterStrategy.MEMORY_LAYOUT;

/**
 * Bounds of the heap that a document takes while it is parsed and described, from the length of its text and the
 * limits of its index. They hold for every text: the measured worst cases reach at most 97% of them. There are two
 * sets of coefficients, for references of 4 and of 8 bytes; the node uses the one of its JVM.
 */
public final class ParseBounds
{
    /** The coefficients of the JVM that runs. */
    public static final ParseBounds NODE = MEMORY_LAYOUT.getReferenceSize() > 4 ? largeReferences() : smallReferences();

    private final long treePerByte;
    private final long treeTextPerByte;
    private final long treePerParsedValue;
    private final long descriptionPerIndexedValue;
    private final long descriptionPerSortValue;
    private final long descriptionFixed;
    private final long descriptionPerSortPath;

    private ParseBounds(long treePerByte,
                        long treeTextPerByte,
                        long treePerParsedValue,
                        long descriptionPerIndexedValue,
                        long descriptionPerSortValue,
                        long descriptionFixed,
                        long descriptionPerSortPath)
    {
        this.treePerByte = treePerByte;
        this.treeTextPerByte = treeTextPerByte;
        this.treePerParsedValue = treePerParsedValue;
        this.descriptionPerIndexedValue = descriptionPerIndexedValue;
        this.descriptionPerSortValue = descriptionPerSortValue;
        this.descriptionFixed = descriptionFixed;
        this.descriptionPerSortPath = descriptionPerSortPath;
    }

    @VisibleForTesting
    static ParseBounds smallReferences()
    {
        return new ParseBounds(32, 6, 200, 780, 280, 12_000, 200);
    }

    @VisibleForTesting
    static ParseBounds largeReferences()
    {
        return new ParseBounds(38, 6, 280, 1_050, 380, 14_000, 280);
    }

    /**
     * @param textBytes the bytes of the text
     * @param maxParsedValues {@code max_parsed_values} of the index
     * @return the bytes of the parsed tree, with the decoded characters and the peak of the parse
     */
    public long tree(long textBytes, int maxParsedValues)
    {
        return Math.min(treePerByte * textBytes, treeTextPerByte * textBytes + treePerParsedValue * maxParsedValues);
    }

    /**
     * @param textBytes the bytes of the text
     * @param maxIndexedValues {@code max_indexed_values} of the index
     * @param maxParsedValues {@code max_parsed_values} of the index
     * @param sortPaths the sort paths of the table
     * @return the bytes of the description of the document and of its Lucene fields
     */
    public long description(long textBytes, int maxIndexedValues, int maxParsedValues, int sortPaths)
    {
        // a value takes at least two bytes of text
        long values = textBytes / 2;
        long indexed = Math.min(maxIndexedValues, values);
        long sortValues = Math.min(Math.min((long) sortPaths * maxIndexedValues, maxParsedValues), values);
        return 3 * textBytes + descriptionPerIndexedValue * indexed + descriptionPerSortValue * sortValues
               + descriptionFixed + descriptionPerSortPath * sortPaths;
    }
}
