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

package org.apache.cassandra.index.json.document;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.json.engine.AnalysisFailedException;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.TextToken;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * Finds the tokens that the path indexes with an analyzer add to a document.
 */
final class TextIndexer implements PathIndexer
{
    private static final Logger logger = LoggerFactory.getLogger(TextIndexer.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    private final List<TextIndex> indexes;
    private final int maxTokens;

    /**
     * The characters, for each of the tokens that a document can have, after which its analysis ends. A text whose
     * tokens are indexed takes some tens, or some hundreds for the grams of a long word; this ends the analysis of one
     * whose tokens are all left out.
     */
    private static final long CHARACTERS_PER_TOKEN = 1_024;

    /**
     * @param maxTokens of a document in one index; the others are left out, and the document is marked
     */
    TextIndexer(List<TextIndex> indexes, int maxTokens)
    {
        this.indexes = indexes;
        this.maxTokens = maxTokens;
    }

    @Override
    public PathIndexValues valuesOf(DocumentKey key, ParsedDocument document)
    {
        PathIndexValues.Builder values = PathIndexValues.builder();
        for (TextIndex index : indexes)
        {
            Tokens tokens = new Tokens(index.paths().size() > 1);
            boolean isWhole;
            try
            {
                isWhole = index.analyze(document.root(), TextIndex.EVERY_PATH, tokens);
            }
            catch (AnalysisFailedException e)
            {
                // as a document that is cut: a query on the words reads the row, and fails as this did
                noSpamLogger.error("The path index {} lacks words of the document of {}, on which its analyzer " +
                                   "failed; every $match on it that reads the row fails until the document changes",
                                   index.name(), key, e);
                isWhole = false;
            }
            values.text(index.nonce(), tokens.tokens, tokens.tokensByPath, !isWhole);
        }
        return values.build();
    }

    private final class Tokens implements TextIndex.TokenVisitor
    {
        private final boolean isByPath;
        private final List<TextToken> tokens = new ArrayList<>();
        private final List<TextToken> tokensByPath = new ArrayList<>();
        private long characters;

        private Tokens(boolean isByPath)
        {
            this.isByPath = isByPath;
        }

        @Override
        public boolean token(Bytes term, int positionIncrement, int path)
        {
            if (tokens.size() == maxTokens)
                return false;
            tokens.add(new TextToken(term, positionIncrement));
            if (isByPath)
                tokensByPath.add(new TextToken(Bytes.wrap(Encodings.pathTokenTerm(path, term.array())),
                                               positionIncrement));
            return true;
        }

        @Override
        public boolean progress(int characters)
        {
            this.characters += characters;
            return this.characters <= maxTokens * CHARACTERS_PER_TOKEN;
        }
    }
}
