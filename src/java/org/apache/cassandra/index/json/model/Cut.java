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

package org.apache.cassandra.index.json.model;

import java.util.Objects;

/**
 * A mark on a document of which a part is not indexed.
 */
public final class Cut
{
    public enum Kind
    {
        /** The value at the path and everything below it may be missing from the index. */
        AT,
        /**
         * The container at the path is indexed, but some of its members or elements, or something below them, are not.
         */
        BELOW
    }

    /** The whole document. */
    public static final Cut AT_ROOT = new Cut(Kind.AT, "");

    private final Kind kind;
    private final String path;

    Cut(Kind kind, String path)
    {
        this.kind = kind;
        this.path = path;
    }

    /**
     * @param path of the value, in the form of {@link EscapedPaths}
     */
    public static Cut at(String path)
    {
        return new Cut(Kind.AT, path);
    }

    /**
     * @param path of the container, in the form of {@link EscapedPaths}
     */
    public static Cut below(String path)
    {
        return new Cut(Kind.BELOW, path);
    }

    public Kind kind()
    {
        return kind;
    }

    /**
     * @return the path in the form of {@link EscapedPaths}
     */
    public String path()
    {
        return path;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof Cut && kind == ((Cut) other).kind && path.equals(((Cut) other).path);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(kind, path);
    }

    @Override
    public String toString()
    {
        return kind + " '" + path + '\'';
    }
}
