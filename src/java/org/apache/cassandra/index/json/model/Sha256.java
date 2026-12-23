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

import java.nio.ByteBuffer;
import java.security.DigestException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import javax.annotation.Nullable;

import io.netty.util.concurrent.FastThreadLocal;

import org.apache.cassandra.index.json.model.JsonValue.ContainerValue;

/**
 * Computes one hash at a time in each thread, and one more inside it. Only {@link #finish} makes garbage, the hash, and
 * so does the platform for a direct buffer.
 */
final class Sha256
{
    private static final int DIGEST_LENGTH = 32;
    private static final int BUFFER_LENGTH = 1024;

    private static final FastThreadLocal<Sha256> INSTANCE = new FastThreadLocal<Sha256>()
    {
        @Override
        protected Sha256 initialValue()
        {
            return new Sha256();
        }
    };

    private final MessageDigest digest;
    private final byte[] buffer = new byte[BUFFER_LENGTH];
    private int length;
    @Nullable
    private Sha256 nested;

    private Sha256()
    {
        try
        {
            digest = MessageDigest.getInstance("SHA-256");
        }
        catch (NoSuchAlgorithmException e)
        {
            // every Java platform has it
            throw new AssertionError(e);
        }
    }

    /**
     * @return the instance of this thread, for one hash: a hash started before and not finished is lost
     */
    static Sha256 start()
    {
        return INSTANCE.get().restart();
    }

    /**
     * @return an instance for a hash that this one needs before it goes on
     */
    Sha256 startNested()
    {
        if (nested == null)
            nested = new Sha256();
        return nested.restart();
    }

    private Sha256 restart()
    {
        digest.reset();
        length = 0;
        return this;
    }

    Sha256 put(byte value)
    {
        reserve(1);
        buffer[length++] = value;
        return this;
    }

    Sha256 putInt(int value)
    {
        reserve(Integer.BYTES);
        Encodings.putInt(buffer, length, value);
        length += Integer.BYTES;
        return this;
    }

    Sha256 putLong(long value)
    {
        reserve(Long.BYTES);
        Encodings.putLong(buffer, length, value);
        length += Long.BYTES;
        return this;
    }

    /**
     * @param bytes its position is not changed
     */
    Sha256 put(ByteBuffer bytes)
    {
        flush();
        digest.update(bytes.duplicate());
        return this;
    }

    Sha256 putUtf8(String string)
    {
        int chars = string.length();
        int from = 0;
        while (from < chars)
        {
            int to = Math.min(chars, from + BUFFER_LENGTH / Utf8.MAX_BYTES_PER_CHAR);
            if (to < chars && Character.isHighSurrogate(string.charAt(to - 1)))
                to--;
            reserve((to - from) * Utf8.MAX_BYTES_PER_CHAR);
            length = Utf8.write(string, from, to, buffer, length, BUFFER_LENGTH);
            from = to;
        }
        return this;
    }

    /**
     * @return the first {@link Encodings#HASH_LENGTH} bytes of the SHA-256 of all that was put
     */
    byte[] finish()
    {
        digest();
        return Arrays.copyOf(buffer, Encodings.HASH_LENGTH);
    }

    /**
     * @return the first eight bytes of the SHA-256 of all that was put
     */
    long finishLong()
    {
        digest();
        return Encodings.getLong(buffer, 0);
    }

    /**
     * Gives the container the hash that {@link #finish} would return.
     */
    void finish(ContainerValue container)
    {
        digest();
        container.setHash(Encodings.getLong(buffer, 0), Encodings.getLong(buffer, Long.BYTES));
    }

    /**
     * Continues with the hash that {@link #finish} of the other one would return.
     */
    Sha256 putHash(Sha256 other)
    {
        other.digest();
        return putLong(Encodings.getLong(other.buffer, 0)).putLong(Encodings.getLong(other.buffer, Long.BYTES));
    }

    /**
     * The start of the buffer receives the whole SHA-256.
     */
    private void digest()
    {
        flush();
        try
        {
            digest.digest(buffer, 0, DIGEST_LENGTH);
        }
        catch (DigestException e)
        {
            // only when the buffer is too small
            throw new AssertionError(e);
        }
    }

    private void reserve(int bytes)
    {
        if (length + bytes > BUFFER_LENGTH)
            flush();
    }

    private void flush()
    {
        digest.update(buffer, 0, length);
        length = 0;
    }
}
