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
import java.util.Random;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.utils.Hex;

import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.hash;
import static org.apache.cassandra.index.json.model.TypedValueEncoderTest.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DocumentVersionTest
{
    private static final String NO_VALUE = Strings.repeat("00", 16);

    @Test
    public void testPublishedBytes()
    {
        String numbers = "0000000000000001" + "0000000000000002" + "00000003" + "0000000000000004";
        assertThat(encoded(DocumentVersion.of(1, 2, 3, 4, ByteBuffer.wrap(utf8("{}")))))
        .isEqualTo(numbers + "44136fa355b3678a1146ad16f7e8649e");
        assertThat(encoded(DocumentVersion.of(1, 2, 3, 4, ByteBuffer.allocate(0))))
        .isEqualTo(numbers + "e3b0c44298fc1c149afbf4c8996fb924");
        assertThat(encoded(DocumentVersion.of(1, 2, 3, 4, null))).isEqualTo(numbers + NO_VALUE);
        // a cell that never expires
        assertThat(encoded(DocumentVersion.of(1, Long.MAX_VALUE, 0, Long.MAX_VALUE, ByteBuffer.wrap(utf8("{}")))))
        .isEqualTo("0000000000000001" + "7fffffffffffffff" + "00000000" + "7fffffffffffffff"
                   + "44136fa355b3678a1146ad16f7e8649e");
    }

    @Test
    public void testBytes()
    {
        ByteBuffer value = ByteBuffer.wrap(utf8("x{}y"), 1, 2);
        assertThat(encoded(DocumentVersion.of(0x0102030405060708L, 1_000, 86_400, -2, value)))
        .isEqualTo("0102030405060708" + "00000000000003e8" + "00015180" + "fffffffffffffffe"
                   + Hex.bytesToHex(hash(utf8("{}"))));
        assertThat(value.remaining()).isEqualTo(2);

        assertThat(encoded(DocumentVersion.of(-1, Long.MAX_VALUE, 0, Long.MAX_VALUE, null)))
        .isEqualTo("ffffffffffffffff" + "7fffffffffffffff" + "00000000" + "7fffffffffffffff" + NO_VALUE);
    }

    @Test
    public void testEmptyValueIsAValue()
    {
        DocumentVersion empty = DocumentVersion.of(1, 2, 3, 4, ByteBuffer.allocate(0));
        assertThat(empty.hasSameValue(DocumentVersion.of(1, 2, 3, 4, null))).isFalse();
        assertThat(empty.isDeletion()).isFalse();
        assertThat(DocumentVersion.of(1, 2, 0, 4, null).isDeletion()).isTrue();
    }

    @Test
    public void testEqualityComparesEveryPart()
    {
        ByteBuffer value = ByteBuffer.wrap(new byte[]{ 1 });
        DocumentVersion version = DocumentVersion.of(1, 2, 3, 4, value);
        assertThat(version).isEqualTo(DocumentVersion.of(1, 2, 3, 4, value.duplicate()));
        assertThat(version).hasSameHashCodeAs(DocumentVersion.of(1, 2, 3, 4, value.duplicate()));
        assertThat(version).isEqualTo(DocumentVersion.decode(version.encode()));
        assertThat(version).isNotEqualTo(DocumentVersion.of(0, 2, 3, 4, value));
        assertThat(version).isNotEqualTo(DocumentVersion.of(1, 0, 3, 4, value));
        assertThat(version).isNotEqualTo(DocumentVersion.of(1, 2, 0, 4, value));
        assertThat(version).isNotEqualTo(DocumentVersion.of(1, 2, 3, 0, value));
        assertThat(version).isNotEqualTo(DocumentVersion.of(1, 2, 3, 4, ByteBuffer.wrap(new byte[]{ 2 })));
    }

    @Test
    public void testHasSameValue()
    {
        DocumentVersion version = DocumentVersion.of(1, 2, 3, 4, ByteBuffer.wrap(utf8("{}")));
        assertThat(version.hasSameValue(DocumentVersion.of(5, 6, 7, 8, ByteBuffer.wrap(utf8("{}"))))).isTrue();
        assertThat(version.hasSameValue(DocumentVersion.of(1, 2, 3, 4, ByteBuffer.wrap(utf8("{ }"))))).isFalse();
        DocumentVersion deletion = DocumentVersion.of(1, 2, 0, 4, null);
        assertThat(deletion.hasSameValue(DocumentVersion.of(2, 3, 0, 5, null))).isTrue();
        assertThat(deletion.hasSameValue(version)).isFalse();
    }

    @Test
    public void testRandomVersionsAreReversible()
    {
        Random random = new Random(1);
        for (int i = 0; i < 10_000; i++)
        {
            byte[] value = new byte[random.nextInt(20)];
            random.nextBytes(value);
            DocumentVersion version = DocumentVersion.of(random.nextLong(), random.nextLong(), random.nextInt(),
                                                         random.nextLong(),
                                                         random.nextInt(4) == 0 ? null : ByteBuffer.wrap(value));
            byte[] bytes = version.encode();
            DocumentVersion decoded = DocumentVersion.decode(bytes);
            assertThat(decoded.timestamp()).isEqualTo(version.timestamp());
            assertThat(decoded.localDeletionTime()).isEqualTo(version.localDeletionTime());
            assertThat(decoded.ttl()).isEqualTo(version.ttl());
            assertThat(decoded.purgeBase()).isEqualTo(version.purgeBase());
            assertThat(decoded.hasSameValue(version)).isTrue();
            assertThat(decoded.encode()).isEqualTo(bytes);
        }
    }

    @Test
    public void testWrongLength()
    {
        for (int length : new int[]{ 0, 43, 45 })
            assertThatThrownBy(() -> DocumentVersion.decode(new byte[length]))
            .isInstanceOf(IllegalArgumentException.class);
    }

    private static String encoded(DocumentVersion version)
    {
        return Hex.bytesToHex(version.encode());
    }
}
