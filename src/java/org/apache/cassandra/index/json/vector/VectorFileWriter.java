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
package org.apache.cassandra.index.json.vector;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.zip.CRC32C;

import io.github.jbellis.jvector.disk.IndexWriter;

import org.apache.cassandra.io.util.BufferedDataOutputStreamPlus;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.SyncUtil;

/**
 * Writes a new file of a vector store from its start to its end, and computes its checksum on the way. jvector writes a
 * graph through it. A file that is closed without {@link #finish} is incomplete.
 */
class VectorFileWriter extends BufferedDataOutputStreamPlus implements IndexWriter
{
    private static final int BUFFER_BYTES = 1 << 18;
    /** A file is synced in steps, so that its end does not wait for gigabytes. */
    private static final long SYNC_STEP_BYTES = 64L << 20;

    private final Output output;
    private final CRC32C checksum = new CRC32C();
    /** The bytes of the buffer that the checksum has, or that do not count. */
    private int inChecksum;
    private boolean isApart;

    VectorFileWriter(Path path, VectorFileHeader.Kind kind, StoreId store, long number) throws IOException
    {
        this(new Output(FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)));
        write(VectorFileHeader.encode(kind, store, number));
    }

    private VectorFileWriter(Output output)
    {
        super(output, BUFFER_BYTES);
        this.output = output;
    }

    @Override
    public boolean hasPosition()
    {
        return true;
    }

    @Override
    public long position()
    {
        return output.position + buffer.position();
    }

    /** Writes bytes that have a checksum of their own, and do not count in that of the file. */
    void writeApart(ByteBuffer bytes) throws IOException
    {
        addToChecksum();
        isApart = true;
        write(bytes);
        addToChecksum();
        isApart = false;
    }

    /** Adds to the checksum what is in the buffer, and not in it yet. */
    private void addToChecksum()
    {
        if (!isApart)
        {
            ByteBuffer bytes = buffer.duplicate();
            bytes.position(inChecksum).limit(buffer.position());
            checksum.update(bytes);
        }
        inChecksum = buffer.position();
    }

    @Override
    protected void doFlush(int count) throws IOException
    {
        addToChecksum();
        super.doFlush(count);
        inChecksum = 0;
    }

    @Override
    public void writeFloats(float[] floats, int offset, int count) throws IOException
    {
        while (count > 0)
        {
            if (buffer.remaining() < Float.BYTES)
                doFlush(Float.BYTES);
            int part = Math.min(count, buffer.remaining() / Float.BYTES);
            buffer.asFloatBuffer().put(floats, offset, part);
            buffer.position(buffer.position() + part * Float.BYTES);
            offset += part;
            count -= part;
        }
    }

    /**
     * Writes what is left, syncs the file and closes it.
     */
    FileSum finish() throws IOException
    {
        doFlush(0);
        output.sync();
        close();
        return new FileSum(output.position, (int) checksum.getValue());
    }

    /** Writes nothing: after a failure the rest of the buffer is of no use. */
    @Override
    public void close() throws IOException
    {
        if (buffer == null)
            return;
        FileUtils.clean(buffer);
        buffer = null;
        output.close();
    }

    private static final class Output implements WritableByteChannel
    {
        private final FileChannel file;
        private long position;
        private long unsynced;

        private Output(FileChannel file)
        {
            this.file = file;
        }

        @Override
        public int write(ByteBuffer source) throws IOException
        {
            int bytes = source.remaining();
            while (source.hasRemaining())
                file.write(source);
            position += bytes;
            unsynced += bytes;
            if (unsynced >= SYNC_STEP_BYTES)
                sync();
            return bytes;
        }

        private void sync() throws IOException
        {
            SyncUtil.force(file, true);
            unsynced = 0;
        }

        @Override
        public boolean isOpen()
        {
            return file.isOpen();
        }

        @Override
        public void close() throws IOException
        {
            file.close();
        }
    }
}
