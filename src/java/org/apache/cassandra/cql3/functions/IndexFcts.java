/*
 * Copyright DataStax, Inc.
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
package org.apache.cassandra.cql3.functions;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import com.google.common.base.Charsets;

import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.model.DocumentProjection;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.sai.analyzer.JSONAnalyzerParser;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.lucene.analysis.Analyzer;

public abstract class IndexFcts
{
    public static void addFunctionsTo(NativeFunctions functions)
    {
        functions.add(new SAIAnalyzeFunction());
        functions.add(new IndexCountFunction());
        functions.add(new IndexScoreFunction());
        functions.add(new JsonProjectFunction());
    }

    /**
     * How many rows match the custom expression of a statement, counted by the index of the expression on the column
     * given as argument. It has no value for a row: the statement that selects it, alone, reads none.
     */
    public static final class IndexCountFunction extends NativeScalarFunction
    {
        private IndexCountFunction()
        {
            super("json_index_count", LongType.instance, UTF8Type.instance);
        }

        @Override
        public ByteBuffer execute(Arguments arguments) throws InvalidRequestException
        {
            throw new InvalidRequestException(name().name + " can only be the whole selection of a SELECT");
        }
    }

    /**
     * The score that the index of the custom expression of a statement gives each row, for the expression on the column
     * given as argument. A selection reads it from the row, see {@link Index#scoresRows}: the function is never executed
     * there, and has no value elsewhere.
     */
    public static final class IndexScoreFunction extends NativeScalarFunction
    {
        private IndexScoreFunction()
        {
            super("json_index_score", FloatType.instance, UTF8Type.instance);
        }

        @Override
        public ByteBuffer execute(Arguments arguments) throws InvalidRequestException
        {
            throw new InvalidRequestException(name().name + " can only be in the selection of a SELECT");
        }
    }

    /**
     * The part of a JSON document that a projection wants, see {@link DocumentProjection}. It is computed from the
     * argument by the coordinator, and needs no index.
     */
    private static final class JsonProjectFunction extends NativeScalarFunction
    {
        private static final int PROJECTION = 1;

        private JsonProjectFunction()
        {
            super("json_project", UTF8Type.instance, UTF8Type.instance, UTF8Type.instance);
        }

        /**
         * The projection is parsed when the argument is set: a constant or a bound value once for all the rows.
         */
        @Override
        public Arguments newArguments(ProtocolVersion version)
        {
            return new FunctionArguments(version,
                                         ArgumentDeserializer.NOOP_DESERIALIZER,
                                         (protocolVersion, buffer) -> parse(buffer));
        }

        @Override
        public void validateConstantArgument(int position, ByteBuffer value) throws InvalidRequestException
        {
            if (position == PROJECTION)
                parse(value);
        }

        private DocumentProjection parse(ByteBuffer projection)
        {
            if (projection == null)
                throw new InvalidRequestException("Function " + name +
                                                  " requires a non-null projection (2nd argument)");
            try
            {
                return DocumentProjection.parse(projection);
            }
            catch (InvalidJsonException e)
            {
                throw new InvalidRequestException("Function " + name + ": invalid projection: " + e.getMessage(), e);
            }
        }

        @Override
        public ByteBuffer execute(Arguments arguments) throws InvalidRequestException
        {
            ByteBuffer document = arguments.get(0);
            if (document == null || !document.hasRemaining())
                return null;

            DocumentProjection projection = arguments.get(PROJECTION);
            try
            {
                return projection.apply(document);
            }
            catch (InvalidJsonException e)
            {
                throw new InvalidRequestException("Function " + name + ": invalid document: " + e.getMessage(), e);
            }
        }
    }

    /**
     * CQL native function to get the tokens produced for given text value and the analyzer defined by the given JSON options.
     */
    private static class SAIAnalyzeFunction extends NativeScalarFunction
    {
        private static final String NAME = "sai_analyze";
        private static final ListType<String> returnType = ListType.getInstance(UTF8Type.instance, false);

        private SAIAnalyzeFunction()
        {
            super(NAME, returnType, UTF8Type.instance, UTF8Type.instance);
        }

        @Override
        public ByteBuffer execute(Arguments arguments) throws InvalidRequestException
        {
            if (arguments.get(0) == null)
                return null;
            String text = arguments.get(0);

            if (arguments.get(1) == null)
                throw new InvalidRequestException("Function " + name + " requires a non-null json_analyzer parameter (2nd argument)");
            String json = arguments.get(1);

            LuceneAnalyzer luceneAnalyzer = null;
            List<String> tokens = new ArrayList<>();
            try (Analyzer analyzer = JSONAnalyzerParser.parse(json).left)
            {
                luceneAnalyzer = new LuceneAnalyzer(UTF8Type.instance, analyzer, new HashMap<>());

                ByteBuffer toAnalyze = ByteBuffer.wrap(text.getBytes(Charsets.UTF_8));
                luceneAnalyzer.reset(toAnalyze);
                ByteBuffer analyzed;

                while (luceneAnalyzer.hasNext())
                {
                    analyzed = luceneAnalyzer.next();
                    tokens.add(ByteBufferUtil.string(analyzed, Charsets.UTF_8));
                }
            }
            catch (Exception ex)
            {
                throw new InvalidRequestException("Function " + name + " unable to analyze text=" + text + " json_analyzer=" + json, ex);
            }
            finally
            {
                if (luceneAnalyzer != null)
                {
                    luceneAnalyzer.end();
                }
            }

            return returnType.decompose(tokens);
        }
    }
}
