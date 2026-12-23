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

package org.apache.cassandra.index.json.document;

import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldType;
import org.apache.cassandra.index.json.model.EscapedPaths;

/**
 * A path with fields of its own in a shard.
 * <p>
 * <b>The names and the types of the fields are part of the format of the index</b>: a change needs a new version of the
 * format.
 */
public final class DedicatedPath
{
    /** Strings. */
    public final FieldDescription strings;
    /** The {@code double} nearest to every number. */
    public final FieldDescription numbers;
    /** The integers that a {@code double} may not hold exactly. */
    public final FieldDescription largeLongs;
    /** Dates. */
    public final FieldDescription dates;
    /** Booleans. */
    public final FieldDescription booleans;
    /** The typed values of the elements of an array. */
    public final FieldDescription elements;
    /** The typed values of arrays and objects, which hold a hash. */
    public final FieldDescription containers;
    /** The lengths of arrays. */
    public final FieldDescription lengths;

    private final String path;
    private final boolean isDeclared;
    private final boolean isBoth;

    /**
     * @param path in the form of {@link EscapedPaths}
     * @param isDeclared whether the path was in the definition of the index when the shard was created
     * @param isBoth whether documents of the shard may have the path in the catch-all fields
     */
    public DedicatedPath(String path, boolean isDeclared, boolean isBoth)
    {
        this.path = path;
        this.isDeclared = isDeclared;
        this.isBoth = isBoth;
        this.strings = FieldDescription.of("s:" + path, FieldType.KEYWORD);
        this.numbers = FieldDescription.of("d:" + path, FieldType.DOUBLE);
        this.largeLongs = FieldDescription.of("l:" + path, FieldType.LONG);
        this.dates = FieldDescription.of("t:" + path, FieldType.LONG);
        this.booleans = FieldDescription.of("b:" + path, FieldType.BOOLEAN);
        this.elements = FieldDescription.of("c:" + path, FieldType.KEYWORD);
        this.containers = FieldDescription.of("h:" + path, FieldType.TERMS);
        this.lengths = FieldDescription.of("n:" + path, FieldType.INT);
    }

    /**
     * @return the path in the form of {@link EscapedPaths}
     */
    public String path()
    {
        return path;
    }

    public boolean isDeclared()
    {
        return isDeclared;
    }

    public boolean isBoth()
    {
        return isBoth;
    }

    @Override
    public String toString()
    {
        return path + (isDeclared ? " declared" : "") + (isBoth ? " both" : "");
    }
}
