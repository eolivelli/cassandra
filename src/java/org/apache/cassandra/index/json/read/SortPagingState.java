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

package org.apache.cassandra.index.json.read;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.utils.MurmurHash;

/**
 * The position of the last row of a page in the paging state of a sorted query, in the place of the partition key: a
 * version, the nonce of the document index, a hash of the text of the expression, each sort key, and the partition key.
 * Another index of the table, created meanwhile, could cut the sort keys elsewhere, so its nonce refuses the state; and
 * a position means nothing in another order, so the text must be the same.
 * <p>
 * Version 3 of the native protocol cannot give back a state of more than 32 KiB, which a long key can need.
 */
final class SortPagingState
{
    private static final byte VERSION = 1;

    private SortPagingState()
    {
    }

    static ByteBuffer encode(SortPosition position, JsonExpression expression)
    {
        byte[] nonce = nonce(expression);
        int size = 1 + Integer.BYTES + nonce.length + 2 * Long.BYTES + Integer.BYTES + position.key().length();
        for (Bytes sortKey : position.sortKeys())
            size += Integer.BYTES + sortKey.length();
        ByteBuffer state = ByteBuffer.allocate(size);
        state.put(VERSION);
        write(nonce, state);
        for (long part : hash(expression))
            state.putLong(part);
        for (Bytes sortKey : position.sortKeys())
            write(sortKey.array(), state);
        write(position.key().array(), state);
        state.flip();
        return state;
    }

    /**
     * @param state of a client, which can be of another statement; its position is not changed
     * @throws InvalidRequestException if it is not a state of this sort on this index
     */
    static SortPosition decode(@Nullable ByteBuffer state, JsonExpression expression, IPartitioner partitioner)
    {
        String index = expression.getTargetIndex().name;
        if (state == null)
            throw invalid(index);
        try
        {
            ByteBuffer in = state.duplicate();
            if (in.get() != VERSION || !Arrays.equals(read(in), nonce(expression))
                || !Arrays.equals(new long[]{ in.getLong(), in.getLong() }, hash(expression)))
                throw invalid(index);
            List<Bytes> sortKeys = new ArrayList<>();
            for (int i = 0; i < expression.sort().keys().size(); i++)
                sortKeys.add(Bytes.wrap(read(in)));
            byte[] key = read(in);
            if (key.length == 0 || in.hasRemaining())
                throw invalid(index);
            return new SortPosition(sortKeys, partitioner.getToken(ByteBuffer.wrap(key)).getLongValue(),
                                    Bytes.wrap(key));
        }
        catch (BufferUnderflowException e)
        {
            throw invalid(index);
        }
    }

    private static InvalidRequestException invalid(String index)
    {
        return new InvalidRequestException("The paging state is not one of this sort by an expression of the index " +
                                           index + ": the text of the expression must be the same on every page");
    }

    private static byte[] nonce(JsonExpression expression)
    {
        return expression.documentIndexNonce().getBytes(StandardCharsets.UTF_8);
    }

    private static long[] hash(JsonExpression expression)
    {
        ByteBuffer text = expression.text();
        long[] hash = new long[2];
        MurmurHash.hash3_x64_128(text, text.position(), text.remaining(), 0, hash);
        return hash;
    }

    private static void write(byte[] bytes, ByteBuffer out)
    {
        out.putInt(bytes.length);
        out.put(bytes);
    }

    private static byte[] read(ByteBuffer in)
    {
        int length = in.getInt();
        // checked before the array is allocated
        if (length < 0 || length > in.remaining())
            throw new BufferUnderflowException();
        byte[] bytes = new byte[length];
        in.get(bytes);
        return bytes;
    }
}
