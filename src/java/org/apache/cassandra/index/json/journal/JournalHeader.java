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

package org.apache.cassandra.index.json.journal;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.vint.VIntCoding;

/**
 * The header of a journal file: what identifies the journal, and where its checkpoint stands in the sequence.
 */
public final class JournalHeader extends JournalValue
{
    /** The boot counter stays below this, since vector ids contain it. */
    public static final int MAX_BOOT_COUNTER = (1 << 24) - 1;

    /** The length of the hash of the definition. */
    public static final int DEFINITION_HASH_BYTES = 16;

    /** The option of the creation nonce of an index, which the options of the index name alike. */
    private static final String NONCE_OPTION = "nonce";

    /** The options that the hash of the definition leaves out: they do not shape the index. */
    static final Set<String> UNHASHED_OPTIONS = Set.of("class_name", "target", NONCE_OPTION);

    private static final SecureRandom SALTS = new SecureRandom();

    private final FormatVersion format;
    private final TableId tableId;
    private final String nonce;
    private final String definitionHash;
    private final long fileNumber;
    private final int bootCounter;
    private final long checkpointSequence;
    private final long salt;

    /**
     * @param format the format of the records of the file
     * @param nonce the creation nonce of the document index, 32 lower-case hexadecimal digits
     * @param definitionHash {@link #definitionHash} of the options of the document index, in lower-case hexadecimal
     * @param checkpointSequence the sequence of the checkpoint that starts the file, from 1
     * @param salt random, drawn for each file: with it, the checksums of the frames cannot be computed without reading
     * the file
     */
    JournalHeader(FormatVersion format,
                  TableId tableId,
                  String nonce,
                  String definitionHash,
                  long fileNumber,
                  int bootCounter,
                  long checkpointSequence,
                  long salt)
    {
        if (bootCounter < 0 || bootCounter > MAX_BOOT_COUNTER)
            throw new IllegalArgumentException("A boot counter out of range: " + bootCounter);
        if (checkpointSequence < 1)
            throw new IllegalArgumentException("Sequences start at 1: " + checkpointSequence);
        this.format = Objects.requireNonNull(format);
        this.tableId = Objects.requireNonNull(tableId);
        this.nonce = Ids.hex(nonce, 16);
        this.definitionHash = Ids.hex(definitionHash, DEFINITION_HASH_BYTES);
        this.fileNumber = Ids.check(fileNumber);
        this.bootCounter = bootCounter;
        this.checkpointSequence = checkpointSequence;
        this.salt = salt;
    }

    /**
     * @return the header of a new file, with a salt of its own drawn from a {@link SecureRandom}
     */
    public static JournalHeader forNewFile(FormatVersion format,
                                           TableId tableId,
                                           String nonce,
                                           String definitionHash,
                                           long fileNumber,
                                           int bootCounter,
                                           long checkpointSequence)
    {
        return new JournalHeader(format, tableId, nonce, definitionHash, fileNumber, bootCounter, checkpointSequence,
                                 SALTS.nextLong());
    }

    /**
     * The hash of the definition: the first 16 bytes of the SHA-256 of the options but {@link #UNHASHED_OPTIONS}, in
     * the order of the UTF-8 bytes of their names, each as the unsigned vint length of its name in UTF-8, the name, the
     * unsigned vint length of its value and the value.
     *
     * @param options the options of the document index as the schema stores them
     * @return the hash in lower-case hexadecimal
     */
    public static String definitionHash(Map<String, String> options)
    {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (Map.Entry<String, String> option : Ids.map(options).entrySet())
        {
            if (UNHASHED_OPTIONS.contains(option.getKey()))
                continue;
            writeWithLength(option.getKey(), bytes);
            writeWithLength(option.getValue(), bytes);
        }
        try
        {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray());
            return Hex.bytesToHex(Arrays.copyOf(hash, DEFINITION_HASH_BYTES));
        }
        catch (NoSuchAlgorithmException e)
        {
            throw new AssertionError("Every JDK has SHA-256", e);
        }
    }

    private static void writeWithLength(String text, ByteArrayOutputStream out)
    {
        byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
        ByteBuffer length = ByteBuffer.allocate(VIntCoding.computeUnsignedVIntSize(utf8.length));
        VIntCoding.writeUnsignedVInt((long) utf8.length, length);
        out.write(length.array(), 0, length.capacity());
        out.write(utf8, 0, utf8.length);
    }

    public FormatVersion format()
    {
        return format;
    }

    public TableId tableId()
    {
        return tableId;
    }

    public String nonce()
    {
        return nonce;
    }

    public String definitionHash()
    {
        return definitionHash;
    }

    public long fileNumber()
    {
        return fileNumber;
    }

    public int bootCounter()
    {
        return bootCounter;
    }

    public long checkpointSequence()
    {
        return checkpointSequence;
    }

    long salt()
    {
        return salt;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "format", format, "tableId", tableId, "nonce", nonce, "definitionHash", definitionHash,
                             "fileNumber", fileNumber, "bootCounter", bootCounter,
                             "checkpointSequence", checkpointSequence, "salt", salt };
    }

    /**
     * @return the fields but the salt, which is never logged nor shown
     */
    @Override
    public String toString()
    {
        return "JournalHeader{format=" + format + ", tableId=" + tableId + ", nonce=" + nonce + ", definitionHash="
               + definitionHash + ", fileNumber=" + fileNumber + ", bootCounter=" + bootCounter
               + ", checkpointSequence=" + checkpointSequence + '}';
    }
}
