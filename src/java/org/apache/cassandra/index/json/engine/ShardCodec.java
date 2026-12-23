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

import java.io.IOException;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.codecs.lucene90.Lucene90PostingsFormat;
import org.apache.lucene.codecs.lucene95.Lucene95Codec;
import org.apache.lucene.codecs.lucene95.Lucene95HnswVectorsFormat;
import org.apache.lucene.codecs.perfield.PerFieldDocValuesFormat;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.codecs.perfield.PerFieldPostingsFormat;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;

/**
 * The formats in which the segments of a shard are written. The name of the codec and of each format is in the files,
 * and is how they are found again to read them, so every format is chosen here by its class, never by a default that
 * another version of Lucene could change. The codec is {@link Lucene95Codec}, under its own name: what it does not
 * have, the format of the keys, is found by the name of the per-field format.
 * <p>
 * The doc values that a lookup reads, the full keys and the versions, are written by a second instance of the doc
 * values format: Lucene groups the fields by instance, so they get files of their own, which the page cache can keep
 * without the other doc values, under the stock name of the format.
 */
final class ShardCodec
{
    private ShardCodec()
    {
    }

    /**
     * A commit, or a segment of it, written with a codec or a format that this release does not have.
     */
    static final class UnsupportedFormatException extends IOException
    {
        UnsupportedFormatException(String message, Throwable cause)
        {
            super(message, cause);
        }
    }

    /**
     * It does not depend on the default codec of the process, which anybody can change.
     *
     * @param isVersion tells the fields of type {@link FieldType#VERSION} by their name
     */
    static Codec create(Predicate<String> isVersion)
    {
        return new Format10(new ShardKeyPostingsFormat(), new Lucene90DocValuesFormat(), isVersion);
    }

    /**
     * For the tests: formats of the keys and of the doc values that a lookup reads that differ.
     */
    @VisibleForTesting
    static Codec create(PostingsFormat keys, DocValuesFormat lookedUp, Predicate<String> isVersion)
    {
        return new Format10(keys, lookedUp, isVersion);
    }

    private static final class Format10 extends Lucene95Codec
    {
        private final PostingsFormat keys;
        private final PostingsFormat postings = new Lucene90PostingsFormat();
        private final DocValuesFormat lookedUp;
        private final DocValuesFormat docValues = new Lucene90DocValuesFormat();
        private final KnnVectorsFormat vectors = new Lucene95HnswVectorsFormat();
        private final Predicate<String> isVersion;

        private Format10(PostingsFormat keys, DocValuesFormat lookedUp, Predicate<String> isVersion)
        {
            this.keys = keys;
            this.lookedUp = lookedUp;
            this.isVersion = isVersion;
        }

        @Override
        public PostingsFormat getPostingsFormatForField(String field)
        {
            return field.equals(LuceneDocuments.KEY) ? keys : postings;
        }

        /**
         * A lookup reads the full key and the version.
         */
        @Override
        public DocValuesFormat getDocValuesFormatForField(String field)
        {
            return field.equals(LuceneDocuments.KEY) || isVersion.test(field) ? lookedUp : docValues;
        }

        @Override
        public KnnVectorsFormat getKnnVectorsFormatForField(String field)
        {
            return vectors;
        }
    }

    /**
     * The fields of a segment as the last commit has them, doc values updates included.
     */
    static FieldInfos fieldInfos(Directory directory, SegmentCommitInfo segment) throws IOException
    {
        String suffix = segment.hasFieldUpdates() ? Long.toString(segment.getFieldInfosGen(), Character.MAX_RADIX) : "";
        return segment.info.getCodec().fieldInfosFormat().read(directory, segment.info, suffix, IOContext.READONCE);
    }

    /**
     * Lucene finds a per-field format by its name when it opens a segment, and tells one that it does not have with an
     * {@link IllegalArgumentException}, as any other wrong argument.
     *
     * @throws UnsupportedFormatException when a field of the commit has a format that this release does not have
     */
    static void checkFormats(Directory directory, SegmentInfos commit) throws IOException
    {
        for (SegmentCommitInfo segment : commit)
        {
            for (FieldInfo field : fieldInfos(directory, segment))
            {
                String postings = checkFormat(segment, field, PerFieldPostingsFormat.PER_FIELD_FORMAT_KEY,
                                              PostingsFormat::forName);
                checkFormat(segment, field, PerFieldDocValuesFormat.PER_FIELD_FORMAT_KEY, DocValuesFormat::forName);
                checkFormat(segment, field, PerFieldKnnVectorsFormat.PER_FIELD_FORMAT_KEY, KnnVectorsFormat::forName);
                if (ShardKeyPostingsFormat.NAME.equals(postings))
                    checkKeysVersion(directory, segment, field);
            }
        }
    }

    /**
     * The version of the format of the keys is in its files: it is read as the opening of the segment would.
     */
    private static void checkKeysVersion(Directory directory, SegmentCommitInfo segment, FieldInfo field)
    throws IOException
    {
        String suffix = field.getAttribute(PerFieldPostingsFormat.PER_FIELD_SUFFIX_KEY);
        if (suffix == null)
            throw new CorruptIndexException("Field " + field.name + " of segment " + segment.info.name +
                                            " has no suffix of its postings", segment.info.name);
        ShardKeyPostingsFormat.checkHeader(directory, segment.info, ShardKeyPostingsFormat.NAME + '_' + suffix);
    }

    /**
     * @return the name of the format, null when the field has none
     */
    @Nullable
    private static String checkFormat(SegmentCommitInfo segment, FieldInfo field, String key,
                                      Function<String, ?> lookup)
    throws UnsupportedFormatException
    {
        String format = field.getAttribute(key);
        if (format == null)
            return null;
        try
        {
            lookup.apply(format);
        }
        catch (IllegalArgumentException e)
        {
            throw new UnsupportedFormatException("Field " + field.name + " of segment " + segment.info.name +
                                                 " has the format " + format + ", which this release does not have", e);
        }
        return format;
    }
}
