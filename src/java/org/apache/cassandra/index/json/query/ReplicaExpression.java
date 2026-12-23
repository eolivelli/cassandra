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

package org.apache.cassandra.index.json.query;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.TreeSet;
import javax.annotation.Nullable;

/**
 * An expression as the coordinator sends it to the replicas: the text of the client after the version of the layout and
 * the nonces of the indexes that the query uses, {@code 1:<nonce>[:<nonce>...]<text>}. A replica compares the nonces
 * with those of its own indexes.
 */
public final class ReplicaExpression
{
    /** What the messages between the nodes can carry. */
    static final int MAX_BYTES = 65_535;

    private static final int NONCE_LENGTH = 32;
    private static final byte VERSION = '1';
    private static final byte SEPARATOR = ':';

    /** What is before the text of an expression that uses the document index only. */
    static final int MIN_PREFIX_BYTES = 1 + 1 + NONCE_LENGTH;

    private final List<String> nonces;
    private final ByteBuffer text;

    private ReplicaExpression(List<String> nonces, ByteBuffer text)
    {
        this.nonces = Collections.unmodifiableList(nonces);
        this.text = text;
    }

    /**
     * @param documentIndexNonce 32 lower-case hexadecimal digits, as the other nonces
     * @param pathIndexNonces those of the path indexes that the expression uses
     * @param text the text of the client; its position is not changed
     * @throws InvalidExpressionException if the result is too large for a message
     */
    public static ByteBuffer encode(String documentIndexNonce, Collection<String> pathIndexNonces, ByteBuffer text)
    throws InvalidExpressionException
    {
        if (pathIndexNonces.contains(documentIndexNonce))
            throw new IllegalArgumentException("The nonce of the document index is also the one of a path index");
        StringBuilder prefix = new StringBuilder();
        prefix.append((char) VERSION);
        append(prefix, documentIndexNonce);
        for (String nonce : new TreeSet<>(pathIndexNonces))
            append(prefix, nonce);

        checkSize(prefix.length(), text);
        ByteBuffer value = ByteBuffer.allocate(prefix.length() + text.remaining());
        value.put(prefix.toString().getBytes(StandardCharsets.US_ASCII)).put(text.duplicate());
        value.flip();
        return value;
    }

    private static void append(StringBuilder prefix, String nonce)
    {
        ByteBuffer bytes = ByteBuffer.wrap(nonce.getBytes(StandardCharsets.UTF_8));
        if (bytes.remaining() != NONCE_LENGTH || !isNonce(bytes, 0))
            throw new IllegalArgumentException("Not a nonce: " + nonce);
        prefix.append((char) SEPARATOR).append(nonce);
    }

    static void checkSize(int prefixBytes, ByteBuffer text) throws InvalidExpressionException
    {
        int available = MAX_BYTES - prefixBytes;
        if (text.remaining() > available)
            throw new InvalidExpressionException("The expression has " + text.remaining() + " bytes, more than " +
                                                 available);
    }

    /**
     * @param value from another node; its position is not changed
     * @return {@code null} when the value does not start with the nonces as {@link #encode} writes them
     */
    @Nullable
    public static ReplicaExpression decode(ByteBuffer value)
    {
        ByteBuffer rest = value.duplicate();
        if (!rest.hasRemaining() || rest.get() != VERSION)
            return null;

        List<String> nonces = new ArrayList<>();
        while (rest.hasRemaining() && rest.get(rest.position()) == SEPARATOR)
        {
            rest.get();
            if (rest.remaining() < NONCE_LENGTH || !isNonce(rest, rest.position()))
                return null;
            byte[] nonce = new byte[NONCE_LENGTH];
            rest.get(nonce);
            nonces.add(new String(nonce, StandardCharsets.US_ASCII));
            // those of the path indexes are in ascending order, each once
            int last = nonces.size() - 1;
            if (last > 1 && nonces.get(last - 1).compareTo(nonces.get(last)) >= 0)
                return null;
        }
        return nonces.isEmpty() ? null : new ReplicaExpression(nonces, rest.slice().asReadOnlyBuffer());
    }

    /**
     * @return whether the value starts as one that a coordinator sends, of any version. The text of an expression never
     * does
     */
    static boolean isEncoded(ByteBuffer value)
    {
        int position = value.position();
        while (position < value.limit() && value.get(position) >= '0' && value.get(position) <= '9')
            position++;
        return position > value.position() && position < value.limit() && value.get(position) == SEPARATOR;
    }

    private static boolean isNonce(ByteBuffer bytes, int start)
    {
        for (int i = start; i < start + NONCE_LENGTH; i++)
        {
            byte b = bytes.get(i);
            if (!((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')))
                return false;
        }
        return true;
    }

    public String documentIndexNonce()
    {
        return nonces.get(0);
    }

    /**
     * @return the nonces of the path indexes that the expression uses, in ascending order
     */
    public List<String> pathIndexNonces()
    {
        return nonces.subList(1, nonces.size());
    }

    /**
     * @return the text of the client
     */
    public ByteBuffer text()
    {
        return text.duplicate();
    }
}
