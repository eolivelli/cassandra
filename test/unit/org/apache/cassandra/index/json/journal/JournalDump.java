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

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * Decodes a journal file of format 1.0 with Murmur3 tokens field by field, from the tables of the design only, and
 * writes one line per field: its bytes in hexadecimal, then its name after {@code #}. It checks the checksums and that
 * each payload, value and item is consumed exactly, and fails on anything else. It shares no code with the reader.
 * An item of a checkpoint, and a field of it, may continue in the next data frame: its line is then cut where the frame
 * ends, and the lines of the end of that frame and of the head of the next one come in between.
 */
final class JournalDump
{
    private static final String[] TYPES = { null, "checkpoint", "checkpoint-data", "checkpoint-end", "generation", "shards",
                                            "shard-failed", "shard-reopened", "flush", "add", "replace", "drop", "abort",
                                            "built", "pending", "confirmed", "retired", "truncate", "settings" };

    private final ByteBuffer in;
    private final List<String> lines = new ArrayList<>();
    private int seed;
    /** The bytes of payloads read. */
    private long logical;
    /** The start of the frame being read. */
    private int frameStart;
    /** The end of the payload of the data frame being read, -1 outside of one. */
    private int dataEnd = -1;
    private int items;
    /** The checksum and the number of bytes of the data of the checkpoint. */
    private final CRC32C dataCrc = new CRC32C();
    private long dataBytes;

    private JournalDump(byte[] file)
    {
        in = ByteBuffer.wrap(file);
    }

    static List<String> dump(byte[] file)
    {
        JournalDump dump = new JournalDump(file);
        dump.file();
        return dump.lines;
    }

    private void file()
    {
        check(new String(bytes(8, "magic"), StandardCharsets.US_ASCII).equals("JSONJRNL"), "magic");
        check(fixed(2, "header version") == 1, "header version");
        check(fixed(2, "header length") == 96, "header length");
        check(fixed(2, "format major") == 1, "format major");
        fixed(2, "format minor");
        bytes(16, "table id");
        bytes(16, "creation nonce");
        bytes(16, "definition hash");
        fixed(8, "file number");
        fixed(4, "boot counter");
        fixed(8, "checkpoint sequence");
        fixed(8, "salt");
        CRC32C crc = new CRC32C();
        crc.update(in.array(), 0, 92);
        seed = (int) fixed(4, "header checksum");
        check(seed == (int) crc.getValue(), "header checksum");
        while (in.hasRemaining())
            frame();
    }

    private void frame()
    {
        int length = head();
        int type = in.get(frameStart + 4);
        String name = type(type);
        if ("checkpoint-data".equals(name))
        {
            dataEnd = in.position() + length;
            while (in.position() < dataEnd)
                item("item " + items++);
            dataEnd = -1;
        }
        else
        {
            long start = logical;
            if (name == null)
                bytes(length, "payload of an unknown type");
            else
                payload(name);
            check(logical - start == length, "payload of " + name + " consumed exactly");
        }
        trailer();
    }

    /**
     * @return the length of the payload of the frame whose head starts here
     */
    private int head()
    {
        frameStart = in.position();
        int length = (int) fixed(4, "payload length");
        String name = type(in.get(in.position()));
        fixed(1, "type " + (name == null ? "unknown" : name));
        fixed(8, "sequence");
        fixed(8, "durable sequence");
        fixed(8, "wall clock");
        check((int) fixed(4, "head checksum") == crc(frameStart, 29), "head checksum");
        if ("checkpoint-data".equals(name))
        {
            check(length <= in.remaining(), "data within the file");
            dataCrc.update(in.array(), in.position(), length);
            dataBytes += length;
        }
        return length;
    }

    private void trailer()
    {
        int checksumAt = in.position();
        check((int) fixed(4, "frame checksum") == crc(frameStart, checksumAt - frameStart), "frame checksum");
        int padding = (8 - in.position() % 8) % 8;
        if (padding > 0)
        {
            for (byte b : raw(padding, "padding"))
                check(b == 0, "padding");
        }
    }

    /**
     * Ends the data frame whose payload is read whole, and reads the head of the next one, which must be a data frame.
     */
    private void nextDataFrame()
    {
        int saved = dataEnd;
        dataEnd = -1;
        trailer();
        int length = head();
        check("checkpoint-data".equals(type(in.get(frameStart + 4))), "an item continued in a data frame");
        check(saved > 0, "in a data frame");
        dataEnd = in.position() + length;
    }

    private static String type(int code)
    {
        return code > 0 && code < TYPES.length ? TYPES[code] : null;
    }

    private int crc(int start, int length)
    {
        CRC32C crc = new CRC32C();
        crc.update(seed >>> 24);
        crc.update(seed >>> 16);
        crc.update(seed >>> 8);
        crc.update(seed);
        crc.update(in.array(), start, length);
        return (int) crc.getValue();
    }

    private void payload(String type)
    {
        switch (type)
        {
            case "checkpoint":
                time("time");
                number("next generation id");
                number("next shard id");
                number("low-water mark");
                if (bool("truncate marker present"))
                    value("truncate marker", n -> { code(n + ".step"); time(n + ".truncatedAt"); });
                value("settings", this::settings);
                break;
            case "checkpoint-end":
                check(number("items") == items, "the number of items");
                check(number("bytes") == dataBytes, "the number of bytes of the data");
                check((int) fixedPayload(4, "checksum of the items") == (int) dataCrc.getValue(), "the checksum of the data");
                break;
            case "generation":
                number("id");
                if (bool("generation present"))
                    value("generation", this::generation);
                break;
            case "shards":
                list("removed", this::number);
                list("added", n -> value(n, this::shard));
                if (bool("generation switched present"))
                    number("generation switched");
                list("entries", n -> value(n, this::entry));
                if (bool("moved present"))
                    value("moved", this::target);
                break;
            case "shard-failed":
                number("shard");
                string("reason");
                bool("corrupt");
                number("attempts");
                break;
            case "shard-reopened":
                number("shard");
                break;
            case "flush":
                transaction("transaction");
                number("part times 2, plus 1 when more parts follow");
                number("epoch");
                list("sstables", n -> value(n, this::known));
                list("gaps", n -> value(n, g -> { value(g + ".target", this::target); list(g + ".ranges", this::range); }));
                break;
            case "add":
                transaction("transaction");
                number("part times 2, plus 1 when more parts follow");
                code("cause");
                list("sstables", n -> value(n, a -> { value(a + ".sstable", this::known); list(a + ".ranges", this::range); code(a + ".report"); }));
                list("not indexed", this::sstableId);
                break;
            case "replace":
                transaction("transaction");
                number("part times 2, plus 1 when more parts follow");
                list("inputs", this::sstableId);
                list("outputs", n -> value(n, this::known));
                break;
            case "drop":
                transaction("transaction");
                number("part times 2, plus 1 when more parts follow");
                list("ids", this::sstableId);
                list("entries", n -> value(n, this::entry));
                break;
            case "abort":
                transaction("transaction");
                break;
            case "built":
                code("kind");
                value("target", this::target);
                list("ranges", this::range);
                list("read", this::sstableId);
                number("start sequence");
                break;
            case "pending":
                list("entries", n -> value(n, r -> { value(r + ".entry", this::entry); list(r + ".replaces", this::sstableId); }));
                if (bool("kept present"))
                    list("kept", this::range);
                break;
            case "confirmed":
                number("epoch");
                break;
            case "retired":
                code("kind");
                number("value");
                break;
            case "truncate":
                code("step");
                time("truncatedAt");
                list("sstables", n -> value(n, this::truncated));
                list("entries", n -> value(n, this::entry));
                list("removed", this::number);
                list("added", n -> value(n, this::shard));
                list("retired", this::number);
                break;
            case "settings":
                settings("settings");
                break;
            default:
                throw new AssertionError(type);
        }
    }

    private void item(String name)
    {
        long kind = number(name + ".kind");
        long length = number(name + ".length");
        long end = logical + length;
        switch ((int) kind)
        {
            case 1:
                generation(name + " generation");
                break;
            case 2:
                shard(name + " shard");
                break;
            case 3:
                number(name + " ended epoch");
                break;
            case 4:
                known(name + " known sstable");
                break;
            case 5:
                value(name + " pending entry", this::entry);
                list(name + " sequences", this::number);
                break;
            case 6:
                truncated(name + " truncated sstables");
                break;
            case 7:
                number(name + " open transaction.sequence");
                number(name + " open transaction.type");
                int payload = (int) number(name + " open transaction.payload length");
                bytes(payload, name + " open transaction.payload");
                break;
            default:
                bytes((int) length, name + " of an unknown kind");
        }
        check(logical == end, name + " consumed exactly");
    }

    private interface Fields
    {
        void read(String name);
    }

    private void value(String name, Fields fields)
    {
        long length = number(name + " length");
        long end = logical + length;
        fields.read(name);
        check(logical == end, name + " consumed exactly");
    }

    private void list(String name, Fields element)
    {
        long count = number(name + " count");
        for (int i = 0; i < count; i++)
            element.read(name + '[' + i + ']');
    }

    private void target(String name)
    {
        code(name + ".kind");
        number(name + ".id");
    }

    private void known(String name)
    {
        sstableId(name + ".id");
        number(name + ".data length");
        code(name + ".check kind");
        int length = (int) number(name + ".check length");
        check(length <= 64, "check length");
        bytes(length, name + ".check");
        token(name + ".first");
        token(name + ".last");
    }

    private void entry(String name)
    {
        value(name + ".target", this::target);
        list(name + ".ranges", this::range);
        if (bool(name + ".has source"))
            sstableId(name + ".source");
        else
            code(name + ".mode");
        code(name + ".cause");
        code(name + ".report");
        time(name + ".since");
    }

    private void definition(String name)
    {
        string(name + ".name");
        bytes(16, name + ".nonce");
        map(name + ".options");
    }

    private void generation(String name)
    {
        number(name + ".id");
        code(name + ".state");
        value(name + ".document index", this::definition);
        list(name + ".path indexes", n -> value(n, this::definition));
        map(name + ".analyzer versions");
        format(name + ".format");
    }

    private void shard(String name)
    {
        number(name + ".id");
        number(name + ".generation");
        range(name + ".slice");
        string(name + ".data directory");
        number(name + ".split factor");
        string(name + ".Lucene version");
        code(name + ".state");
        list(name + ".replaces", this::number);
        if (bool(name + ".failure present"))
            string(name + ".failure");
        bool(name + ".corrupt");
        number(name + ".attempts");
    }

    private void settings(String name)
    {
        bool(name + ".disabled");
        bool(name + ".reads disabled");
        bool(name + ".builds paused");
        map(name + ".overrides");
        format(name + ".format");
    }

    private void truncated(String name)
    {
        string(name + ".data directory");
        list(name + ".ids", this::sstableId);
    }

    private void format(String name)
    {
        check(number(name + ".major") <= 65535, "major");
        check(number(name + ".minor") <= 65535, "minor");
    }

    private void map(String name)
    {
        long count = number(name + " count");
        byte[] previous = null;
        for (int i = 0; i < count; i++)
        {
            byte[] key = string(name + '[' + i + "].key");
            check(previous == null || compareUnsigned(previous, key) < 0, "keys in order");
            string(name + '[' + i + "].value");
            previous = key;
        }
    }

    private static int compareUnsigned(byte[] a, byte[] b)
    {
        for (int i = 0; i < Math.min(a.length, b.length); i++)
        {
            int c = Integer.compare(a[i] & 0xff, b[i] & 0xff);
            if (c != 0)
                return c;
        }
        return Integer.compare(a.length, b.length);
    }

    private void range(String name)
    {
        token(name + ".left");
        token(name + ".right");
    }

    private void token(String name)
    {
        check(fixedPayload(4, name + " length") == 8, "a Murmur3 token is 8 bytes");
        fixedPayload(8, name);
    }

    private void sstableId(String name)
    {
        long kind = number(name + ".kind");
        int length = (int) number(name + ".length");
        byte[] bytes = bytes(length, name + ".bytes");
        check(kind != 0 || (length == 4 && bytes[0] >= 0), "sequence id");
        check((kind != 1 && kind != 2) || length == 16, "16 bytes");
    }

    private void transaction(String name)
    {
        check(((bytes(16, name)[6] >> 4) & 0xf) == 1, "UUID of version 1");
    }

    private byte[] string(String name)
    {
        int length = (int) number(name + " length");
        byte[] bytes = bytes(length, name);
        try
        {
            StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes));
        }
        catch (CharacterCodingException e)
        {
            throw new AssertionError(name + " is not UTF-8");
        }
        return bytes;
    }

    private boolean bool(String name)
    {
        long value = bytes(1, name)[0];
        check(value == 0 || value == 1, "boolean");
        return value == 1;
    }

    private void code(String name)
    {
        number(name);
    }

    private void time(String name)
    {
        number(name);
    }

    private long number(String name)
    {
        int first = peek() & 0xff;
        int extra = Integer.numberOfLeadingZeros(~first & 0xff) - 24;
        byte[] bytes = bytes(1 + extra, name);
        long value = extra == 8 ? 0 : first & (0xff >> extra);
        for (int i = 1; i <= extra; i++)
            value = (value << 8) | (bytes[i] & 0xff);
        return value;
    }

    private long fixedPayload(int length, String name)
    {
        long value = 0;
        for (byte b : bytes(length, name))
            value = (value << 8) | (b & 0xff);
        return value;
    }

    /**
     * @return a number of the given bytes of the header or of a frame, outside of the payloads
     */
    private long fixed(int length, String name)
    {
        byte[] bytes = raw(length, name);
        long value = 0;
        for (byte b : bytes)
            value = (value << 8) | (b & 0xff);
        return value;
    }

    private byte peek()
    {
        if (dataEnd >= 0 && in.position() == dataEnd)
            nextDataFrame();
        check(in.hasRemaining(), "a byte within the file");
        return in.get(in.position());
    }

    /**
     * @return the next bytes of a payload, which continue in the next data frame when this one ends before them
     */
    private byte[] bytes(int length, String name)
    {
        check(length >= 0, name + " of a length");
        byte[] bytes = new byte[length];
        int read = 0;
        while (dataEnd >= 0 && in.position() + (length - read) > dataEnd)
        {
            byte[] part = raw(dataEnd - in.position(), name + " (part)");
            System.arraycopy(part, 0, bytes, read, part.length);
            read += part.length;
            nextDataFrame();
        }
        byte[] rest = raw(length - read, name);
        System.arraycopy(rest, 0, bytes, read, rest.length);
        logical += length;
        return bytes;
    }

    private byte[] raw(int length, String name)
    {
        check(length >= 0 && length <= in.remaining(), name + " within the file");
        byte[] bytes = new byte[length];
        in.get(bytes);
        if (length == 0)
            return bytes;
        StringBuilder line = new StringBuilder();
        for (byte b : bytes)
            line.append(String.format("%02x", b & 0xff));
        line.append(" # ").append(name);
        lines.add(line.toString());
        return bytes;
    }

    private static void check(boolean condition, String what)
    {
        if (!condition)
            throw new AssertionError("Not " + what);
    }
}
