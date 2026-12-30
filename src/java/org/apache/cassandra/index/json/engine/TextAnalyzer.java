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

/**
 * Splits a text into the tokens under which it is found. A definition always gives the same tokens for a text: the
 * documents of an index, its queries and the test of a row rely on it.
 * <p>
 * Safe to share between threads.
 */
public interface TextAnalyzer
{
    /**
     * Longer tokens are left out, in documents and in queries. Inside an analyzer this is the most characters of a
     * token that a part gives to the next one.
     */
    int MAX_TOKEN_BYTES = 8_192;

    /**
     * Gives the tokens of the text in order, until the visitor asks for no more. The positions of the tokens that the
     * analyzer removes or that are too long are in the increment of the next one.
     *
     * @param text well-formed
     * @param visitor it must not use this analyzer
     * @return the positions between the last token given and the end of the text, which only removed tokens leave; 0
     * when the visitor stopped
     * @throws AnalysisFailedException if the analyzer fails on the text, which it then does each time; what the visitor
     * throws comes through as it is
     */
    int analyze(String text, Visitor visitor);

    /**
     * @return a bound, for each byte of a JSON string in UTF-8 with its quotes, of the number of tokens and of their
     * bytes
     */
    long expansion();

    /**
     * @param textBytes the bytes of a string
     * @return the most bytes of heap that its analysis takes beside the tokens given
     */
    long bufferBytes(long textBytes);

    interface Visitor
    {
        /**
         * @param positionIncrement as {@link TextToken#positionIncrement()}; at least 1 for the first token of a text
         * @param positionLength the positions that the token stands for when the analyzer gives a graph of tokens, one
         * path of which has several words where another has fewer, else 1
         * @return whether to go on
         */
        boolean token(Bytes term, int positionIncrement, int positionLength);

        /**
         * Called at least once for every few thousand characters that are read or that the parts of the analyzer give
         * to each other, whether tokens come out or not, and with the rest at the end of a text that {@link #token} did
         * not stop: the work of an analysis is in proportion to their number.
         *
         * @param characters since the last call for this text
         * @return whether to go on
         */
        boolean progress(int characters);
    }
}
