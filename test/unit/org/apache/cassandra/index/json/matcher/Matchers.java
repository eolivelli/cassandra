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

package org.apache.cassandra.index.json.matcher;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.query.FilterLimits;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.InvalidExpressionException;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.ReplicaExpression;
import org.apache.cassandra.index.json.query.TextIndexes;

/**
 * The matchers of a filter written as JSON: that of a coordinator and that of a replica.
 */
final class Matchers
{
    static final int MAX_NUMBER_LENGTH = 100;
    static final BooleanSupplier NEVER = () -> false;

    private static final String NONCE = "00112233445566778899aabbccddeeff";
    private static final FilterLimits LIMITS = FilterLimits.builder().maxInValues(1_000).maxProperties(100)
                                                           .maxObjects(1_000).maxDepth(100).build();

    private Matchers()
    {
    }

    /**
     * @param keyType {@code null} for a partition key of several columns
     */
    static JsonMatcher onCoordinator(String filter, @Nullable AbstractType<?> keyType)
    throws InvalidExpressionException
    {
        return onCoordinator(filter, keyType, MAX_NUMBER_LENGTH);
    }

    static JsonMatcher onCoordinator(String filter, @Nullable AbstractType<?> keyType, int maxNumberLength)
    throws InvalidExpressionException
    {
        ByteBuffer text = expression(filter);
        return matcher(QueryExpressionParser.parseStatement(text, maxNumberLength, PathTree.EMPTY,
                                                            IndexedPaths.EVERYTHING, TextIndexes.NONE, LIMITS),
                       keyType);
    }

    static JsonMatcher onReplica(String filter, @Nullable AbstractType<?> keyType) throws InvalidExpressionException
    {
        return onReplica(filter, keyType, MAX_NUMBER_LENGTH);
    }

    static JsonMatcher onReplica(String filter, @Nullable AbstractType<?> keyType, int maxNumberLength)
    throws InvalidExpressionException
    {
        ByteBuffer value = ReplicaExpression.encode(NONCE, List.of(), expression(filter));
        return matcher(QueryExpressionParser.parseReplica(ReplicaExpression.decode(value), maxNumberLength,
                                                          IndexedPaths.EVERYTHING, TextIndexes.NONE), keyType);
    }

    private static JsonMatcher matcher(QueryExpression expression, @Nullable AbstractType<?> keyType)
    throws InvalidExpressionException
    {
        IdType idType = keyType == null ? null : new IdType(keyType, expression.maxNumberLength());
        return new JsonMatcher(new IdConditions(expression, idType));
    }

    private static ByteBuffer expression(String filter)
    {
        return utf8("{\"filter\":" + filter + '}');
    }

    static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * @return the bytes in a buffer of the kind given, with other bytes around them
     */
    static ByteBuffer buffer(byte[] bytes, int kind)
    {
        ByteBuffer buffer = kind % 2 == 0 ? ByteBuffer.allocate(bytes.length + 2)
                                          : ByteBuffer.allocateDirect(bytes.length + 2);
        buffer.put((byte) '}').put(bytes).put((byte) '{');
        buffer.position(1).limit(bytes.length + 1);
        return kind >= 2 ? buffer.slice().asReadOnlyBuffer() : buffer;
    }
}
