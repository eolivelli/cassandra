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

package org.apache.cassandra.index.json.engine;

import com.google.common.base.Preconditions;

/**
 * The name and the type of a field.
 */
public final class FieldDescription
{
    /**
     * The partition key. Written by the engine from the {@link DocumentKey}; queries on its terms use this description.
     */
    public static final FieldDescription KEY = new FieldDescription("_pk", FieldType.KEY);

    /**
     * The token, by which a shard is sorted. Written by the engine from the {@link DocumentKey}.
     */
    public static final FieldDescription TOKEN = new FieldDescription("_token", FieldType.INDEXED_LONG_VALUE);

    /**
     * The mark of the tombstones. Written by the engine, see {@link DocumentDescription#tombstone}.
     */
    static final String TOMBSTONE_NAME = "_dead";

    /**
     * Start of the names of the fields with the vector ids: the rest is the nonce of the vector index.
     */
    public static final String VECTOR_ID_PREFIX = "_vord:";

    /**
     * Start of the names of the fields with the vector hashes: the rest is the nonce of the vector index.
     */
    public static final String VECTOR_HASH_PREFIX = "_vvh:";

    private final String name;
    private final FieldType type;

    private FieldDescription(String name, FieldType type)
    {
        this.name = name;
        this.type = type;
    }

    public static FieldDescription of(String name, FieldType type)
    {
        Preconditions.checkArgument(!name.isEmpty(), "A field needs a name");
        Preconditions.checkArgument(type != FieldType.KEY && !name.equals(KEY.name) && !name.equals(TOKEN.name)
                                    && !name.equals(TOMBSTONE_NAME),
                                    "Field %s of type %s is written by the engine", name, type);
        Preconditions.checkArgument(type == FieldType.LONG_VALUE || !isVectorField(name),
                                    "Vector field %s of type %s", name, type);
        return new FieldDescription(name, type);
    }

    private static boolean isVectorField(String name)
    {
        return name.startsWith(VECTOR_ID_PREFIX) || name.startsWith(VECTOR_HASH_PREFIX);
    }

    public static FieldDescription vectorId(String nonce)
    {
        return of(VECTOR_ID_PREFIX + nonce, FieldType.LONG_VALUE);
    }

    public static FieldDescription vectorHash(String nonce)
    {
        return of(VECTOR_HASH_PREFIX + nonce, FieldType.LONG_VALUE);
    }

    public String name()
    {
        return name;
    }

    public FieldType type()
    {
        return type;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof FieldDescription
               && type == ((FieldDescription) other).type
               && name.equals(((FieldDescription) other).name);
    }

    @Override
    public int hashCode()
    {
        return name.hashCode();
    }

    @Override
    public String toString()
    {
        return name;
    }
}
