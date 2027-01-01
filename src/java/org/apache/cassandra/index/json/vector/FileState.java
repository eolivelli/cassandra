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
package org.apache.cassandra.index.json.vector;

import java.io.IOException;
import java.nio.file.NoSuchFileException;

/**
 * What is known of the content of a file, or of the files of a segment.
 */
public enum FileState
{
    /** No damage is known. */
    READY,
    /**
     * Only for a segment: what {@link VectorSegment#damagedParts} names is damaged, and can be made again from the
     * vectors, in which no damage is known.
     */
    REBUILDABLE,
    /** The file is damaged or missing; of a segment the vectors, the ids, the tokens or the keys are. */
    LOST,
    /** The system did not read the file, which says nothing of its content: it is to be tried again. */
    UNREADABLE;

    /** @return the state of a file that could not be opened */
    static FileState of(IOException e)
    {
        return e instanceof CorruptVectorFileException || e instanceof NoSuchFileException ? LOST : UNREADABLE;
    }
}
