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

import org.apache.cassandra.index.json.engine.AnalysisFailedException;
import org.apache.cassandra.index.json.engine.LuceneTextAnalyzer;
import org.apache.cassandra.index.json.engine.TextAnalyzer;

/**
 * As {@code standard}, but fails on one text, and goes on with another one until it is stopped: no analyzer that an
 * index accepts is known to do either.
 */
public final class FailingAnalyzer implements TextAnalyzer
{
    public static final String BAD = "badtext";
    public static final String ENDLESS = "endlesstext";

    private final TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("standard");

    @Override
    public int analyze(String text, Visitor visitor)
    {
        if (text.equals(BAD))
            throw new AnalysisFailedException(new StackOverflowError("injected"));
        if (text.equals(ENDLESS))
        {
            for (int i = 0; visitor.progress(4096); i++)
            {
                if (i == 100_000)
                    throw new AssertionError("The analysis was not stopped");
            }
            return 0;
        }
        return analyzer.analyze(text, visitor);
    }

    @Override
    public long expansion()
    {
        return analyzer.expansion();
    }

    @Override
    public long bufferBytes(long textBytes)
    {
        return analyzer.bufferBytes(textBytes);
    }
}
