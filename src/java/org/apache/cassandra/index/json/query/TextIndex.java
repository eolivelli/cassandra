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

import java.util.List;

import com.google.common.base.Preconditions;

import org.apache.cassandra.index.json.engine.AnalysisFailedException;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.TextAnalyzer;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.PathPattern;

/**
 * A path index with an analyzer: the text of a document that it covers and the tokens of that text. The document
 * builder, the queries and the matcher all take them from here, so that they agree.
 */
public final class TextIndex
{
    /** Stands for all the paths of the index in place of the position of one. */
    public static final int EVERY_PATH = -1;

    /** The positions between the end of a value and the next one, over those of its removed tokens. */
    private static final int POSITION_GAP = 100;
    private static final int CHARACTERS_BETWEEN_CHECKS = 4_096;

    private final String name;
    private final String nonce;
    private final List<PathPattern> paths;
    private final TextAnalyzer indexAnalyzer;
    private final TextAnalyzer queryAnalyzer;

    /**
     * @param name of the index with its table, for the log
     * @param paths the entries that the index declares, in their order: no string of a document is at two of them
     */
    public TextIndex(String name,
                     String nonce,
                     List<PathPattern> paths,
                     TextAnalyzer indexAnalyzer,
                     TextAnalyzer queryAnalyzer)
    {
        Preconditions.checkArgument(!paths.isEmpty(), "No path");
        this.name = name;
        this.nonce = nonce;
        this.paths = List.copyOf(paths);
        this.indexAnalyzer = indexAnalyzer;
        this.queryAnalyzer = queryAnalyzer;
    }

    public String name()
    {
        return name;
    }

    public String nonce()
    {
        return nonce;
    }

    public List<PathPattern> paths()
    {
        return paths;
    }

    /**
     * @return as {@link TextAnalyzer#expansion}, for the text of the documents
     */
    public long expansion()
    {
        return indexAnalyzer.expansion();
    }

    /**
     * @return as {@link TextAnalyzer#bufferBytes}, for the text of the documents
     */
    public long bufferBytes(long textBytes)
    {
        return indexAnalyzer.bufferBytes(textBytes);
    }

    TextAnalyzer queryAnalyzer()
    {
        return queryAnalyzer;
    }

    /** The name of the index in a message: its paths. */
    String quotedPaths()
    {
        StringBuilder names = new StringBuilder();
        for (PathPattern path : paths)
            names.append(names.length() == 0 ? "" : ", ").append(path.normalized());
        return EscapedPaths.quote(names.toString());
    }

    public interface TokenVisitor
    {
        /**
         * @param positionIncrement the distance to the token before it in the document; at least 1 for the first one
         * @param path the position in {@link #paths()} of the path that has the token
         * @return whether to go on
         */
        boolean token(Bytes term, int positionIncrement, int path);

        /**
         * Called for every few thousand characters that the analyzer goes through, as
         * {@link TextAnalyzer.Visitor#progress} counts them, over all the values: many short ones count as a long one.
         *
         * @param characters since the last call for this document
         * @return whether to go on
         */
        boolean progress(int characters);
    }

    /**
     * Gives the tokens of a document: path by path, the values of a path in the order of the document.
     *
     * @param path the position of the only path to look at, or {@link #EVERY_PATH}
     * @return false when the visitor stopped
     * @throws AnalysisFailedException with the name of this index if the analyzer fails on a value
     */
    public boolean analyze(ObjectValue document, int path, TokenVisitor visitor)
    {
        Values values = new Values(visitor);
        if (path != EVERY_PATH)
            return values.visit(document, path);
        for (int i = 0; i < paths.size(); i++)
        {
            if (!values.visit(document, i))
                return false;
        }
        return true;
    }

    /**
     * Analyzes the values one after the other, as one text with gaps.
     */
    private final class Values implements PathPattern.StringVisitor, TextAnalyzer.Visitor
    {
        private final TokenVisitor visitor;
        private int path;
        /** The positions since the last token, before the value that is analyzed. */
        private int skipped;
        /** Those that the visitor was not told. */
        private int characters;
        private boolean isStopped;

        private Values(TokenVisitor visitor)
        {
            this.visitor = visitor;
        }

        private boolean visit(ObjectValue document, int path)
        {
            this.path = path;
            return paths.get(path).visitStrings(document, this);
        }

        @Override
        public boolean string(String text)
        {
            // an empty value takes a time too
            if (!progress(1))
                return false;
            // the tokens change the positions skipped before
            int left;
            try
            {
                left = indexAnalyzer.analyze(text, this);
            }
            catch (AnalysisFailedException e)
            {
                throw new AnalysisFailedException(name, e.getCause());
            }
            skipped += left + POSITION_GAP;
            return !isStopped;
        }

        @Override
        public boolean token(Bytes term, int positionIncrement, int positionLength)
        {
            int increment = skipped + positionIncrement;
            skipped = 0;
            isStopped = !visitor.token(term, increment, path);
            return !isStopped;
        }

        @Override
        public boolean progress(int characters)
        {
            this.characters += characters;
            if (this.characters < CHARACTERS_BETWEEN_CHECKS)
                return true;
            isStopped = !visitor.progress(this.characters);
            this.characters = 0;
            return !isStopped;
        }
    }
}
