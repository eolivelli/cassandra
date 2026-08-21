/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.cql3;

import java.util.Collections;
import java.util.List;
import java.util.Locale;

import org.apache.cassandra.cql3.restrictions.Restriction;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.statements.Bound;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * A pseudo-function relation over the {@code :} (analyzer match) operator, e.g.
 * {@code col : any('quick brown')} or {@code col : all('quick brown')}
 * (opensearch-catchup W3-T5, text-queries Area 7).
 * <p>
 * The grammar parses the function name generically (any identifier followed by an argument list), so new
 * pseudo-functions ({@code phrase}, {@code fuzzy}, {@code regexp}, {@code wildcard}, ...) can be added by
 * registering their name here, without further grammar changes. Unknown names are rejected at preparation time
 * with the list of supported functions.
 * <p>
 * Supported today:
 * <ul>
 *   <li>{@code all(text)} — explicit alias of the plain {@code col : text} AND-of-tokens semantics
 *       ({@link Operator#ANALYZER_MATCHES});</li>
 *   <li>{@code any(text)} — OR-of-tokens semantics ({@link Operator#MATCH_ANY});</li>
 *   <li>{@code any(text, n)} — reserved for minimum_should_match (N-of-M); only {@code n = 1} (equivalent to
 *       {@code any(text)}) is currently accepted, {@code n > 1} is rejected with a clear message;</li>
 *   <li>{@code phrase(text[, slop])} — Lucene {@code match_phrase}-style exact-adjacency matching over an
 *       analyzed index with stored token positions ({@code 'index_positions': 'true'},
 *       {@link Operator#PHRASE}, opensearch-catchup W3-phrase); only {@code slop = 0} (the default) is
 *       currently accepted, sloppy matching is rejected with a clear message;</li>
 *   <li>{@code wildcard(pattern)} — Lucene-style wildcard matching ({@code *}/{@code ?}/{@code \} escapes,
 *       {@link Operator#WILDCARD}); requires a non-analyzed index (opensearch-catchup W3-T8);</li>
 *   <li>{@code regexp(pattern)} — anchored Lucene {@code RegExp} matching ({@link Operator#REGEXP}); requires a
 *       non-analyzed index (opensearch-catchup W3-T8);</li>
 *   <li>{@code fuzzy(term[, maxEdits])} — Damerau-Levenshtein fuzzy matching ({@link Operator#FUZZY});
 *       {@code maxEdits} must be 1 or 2 and defaults to 2 (the Lucene {@code FuzzyQuery} default); requires a
 *       non-analyzed index (opensearch-catchup W3-T8).</li>
 * </ul>
 */
public final class AnalyzerFunctionRelation extends Relation
{
    /** The pseudo-function names known today, in the order they should be listed in error messages. */
    public static final List<String> SUPPORTED_FUNCTIONS = List.of("any", "all", "phrase", "wildcard", "regexp", "fuzzy");

    /**
     * Whether the given raw identifier text (as lexed, before CQL lowercasing) names a registered
     * pseudo-function. Used by the grammar to gate the pseudo-function relation alternative: any other
     * unqualified {@code identifier(} after {@code :} keeps its pre-existing meaning of a function-call term,
     * so existing queries like {@code v : blobastext(0xAB)} and UDF calls are unaffected.
     */
    public static boolean isSupportedFunction(String rawName)
    {
        if (rawName == null)
            return false;
        for (String supported : SUPPORTED_FUNCTIONS)
            if (supported.equalsIgnoreCase(rawName))
                return true;
        return false;
    }

    public static final String UNKNOWN_FUNCTION_ERROR =
        "Unknown analyzer matching function '%s' in '%s : %s(...)'. Supported functions are: %s. " +
        "To call a regular CQL function on the right-hand side of ':', qualify it with its keyspace or quote its name.";
    public static final String WRONG_ARGUMENT_COUNT_ERROR =
        "Analyzer matching function '%s' on column %s expects %s, but %d arguments were given.";
    public static final String MIN_SHOULD_MATCH_NOT_A_CONSTANT_ERROR =
        "The minimum_should_match argument of '%s : any(...)' must be an integer literal.";
    public static final String MIN_SHOULD_MATCH_INVALID_ERROR =
        "The minimum_should_match argument of '%s : any(...)' must be a positive integer, but got %s.";
    public static final String MIN_SHOULD_MATCH_NOT_SUPPORTED_ERROR =
        "minimum_should_match > 1 is not supported yet for '%s : any(...)' (got %d). " +
        "Only any(<text>) and any(<text>, 1) are currently supported.";
    public static final String MAX_EDITS_NOT_A_CONSTANT_ERROR =
        "The maxEdits argument of '%s : fuzzy(...)' must be an integer literal.";
    public static final String MAX_EDITS_INVALID_ERROR =
        "The maxEdits argument of '%s : fuzzy(...)' must be 1 or 2, but got %s.";
    public static final String SLOP_NOT_A_CONSTANT_ERROR =
        "The slop argument of '%s : phrase(...)' must be an integer literal.";
    public static final String SLOP_INVALID_ERROR =
        "The slop argument of '%s : phrase(...)' must be a non-negative integer, but got %s.";
    public static final String SLOP_NOT_SUPPORTED_ERROR =
        "Sloppy phrase matching is not supported yet for '%s : phrase(...)' (got slop %d). " +
        "Only exact adjacency, i.e. phrase(<text>) and phrase(<text>, 0), is currently supported.";

    private final ColumnIdentifier entity;
    private final String functionName;
    private final List<Term.Raw> args;

    public AnalyzerFunctionRelation(ColumnIdentifier entity, String functionName, List<Term.Raw> args)
    {
        this.entity = entity;
        this.functionName = functionName.toLowerCase(Locale.US);
        this.args = args == null ? Collections.emptyList() : args;

        // Unknown names keep the ANALYZER_MATCHES dispatch and are rejected with UNKNOWN_FUNCTION_ERROR when the
        // relation is converted into a restriction (preparation time), so the error is an InvalidRequestException
        // rather than a syntax error, and later tasks can add function names without touching the grammar.
        this.relationType = operatorFor(this.functionName);
    }

    private static Operator operatorFor(String functionName)
    {
        switch (functionName)
        {
            case "any": return Operator.MATCH_ANY;
            case "phrase": return Operator.PHRASE;
            case "wildcard": return Operator.WILDCARD;
            case "regexp": return Operator.REGEXP;
            case "fuzzy": return Operator.FUZZY;
            default: return Operator.ANALYZER_MATCHES; // "all" and unknown names (rejected at preparation time)
        }
    }

    public ColumnIdentifier getEntity()
    {
        return entity;
    }

    public String getFunctionName()
    {
        return functionName;
    }

    @Override
    public Term.Raw getValue()
    {
        return args.isEmpty() ? null : args.get(0);
    }

    @Override
    public List<? extends Term.Raw> getInValues()
    {
        return null;
    }

    /**
     * Validates the function name and its argument list, and returns the prepared query-string term.
     */
    private Term validate(TableMetadata table, VariableSpecifications boundNames)
    {
        if (!SUPPORTED_FUNCTIONS.contains(functionName))
            throw invalidRequest(UNKNOWN_FUNCTION_ERROR,
                                 functionName, entity, functionName, String.join(", ", SUPPORTED_FUNCTIONS));

        if (("all".equals(functionName) || "wildcard".equals(functionName) || "regexp".equals(functionName))
            && args.size() != 1)
            throw invalidRequest(WRONG_ARGUMENT_COUNT_ERROR, functionName, entity, "exactly 1 argument", args.size());

        if (("any".equals(functionName) || "fuzzy".equals(functionName) || "phrase".equals(functionName))
            && (args.isEmpty() || args.size() > 2))
            throw invalidRequest(WRONG_ARGUMENT_COUNT_ERROR, functionName, entity, "1 or 2 arguments", args.size());

        if ("any".equals(functionName) && args.size() == 2)
            validateMinimumShouldMatch(args.get(1));

        if ("phrase".equals(functionName) && args.size() == 2)
            validateSlop(args.get(1));

        ColumnMetadata columnDef = table.getExistingColumn(entity);

        AbstractType<?> type = columnDef.type;
        if (type.isCollection() && type.isMultiCell())
            throw invalidRequest("Collection column '%s' (%s) cannot be restricted by a '%s : %s(...)' relation",
                                 columnDef.name, type.asCQL3Type(), entity, functionName);

        return toTerm(Collections.singletonList(columnDef), args.get(0), table.keyspace, boundNames);
    }

    /**
     * Validates the optional minimum_should_match argument of {@code any(text, n)}. The grammar and this relation
     * are ready for N-of-M semantics, but the plan/post-filter machinery only implements N = 1 today, so any other
     * value is rejected with a clear message.
     */
    private void validateMinimumShouldMatch(Term.Raw raw)
    {
        if (!(raw instanceof Constants.Literal))
            throw invalidRequest(MIN_SHOULD_MATCH_NOT_A_CONSTANT_ERROR, entity);

        int minimumShouldMatch;
        try
        {
            minimumShouldMatch = Integer.parseInt(raw.getText());
        }
        catch (NumberFormatException e)
        {
            throw invalidRequest(MIN_SHOULD_MATCH_INVALID_ERROR, entity, raw.getText());
        }

        if (minimumShouldMatch < 1)
            throw invalidRequest(MIN_SHOULD_MATCH_INVALID_ERROR, entity, raw.getText());

        if (minimumShouldMatch > 1)
            throw invalidRequest(MIN_SHOULD_MATCH_NOT_SUPPORTED_ERROR, entity, minimumShouldMatch);
    }

    /**
     * Validates the optional slop argument of {@code phrase(text, slop)}. The grammar and this relation are
     * ready for sloppy (within-edit-distance) phrase matching, but the index-side verification only implements
     * exact adjacency today, so any slop other than 0 is rejected with a clear message
     * (opensearch-catchup W3-phrase; sloppy matching is a possible phase-2).
     */
    private void validateSlop(Term.Raw raw)
    {
        if (!(raw instanceof Constants.Literal))
            throw invalidRequest(SLOP_NOT_A_CONSTANT_ERROR, entity);

        int slop;
        try
        {
            slop = Integer.parseInt(raw.getText());
        }
        catch (NumberFormatException e)
        {
            throw invalidRequest(SLOP_INVALID_ERROR, entity, raw.getText());
        }

        if (slop < 0)
            throw invalidRequest(SLOP_INVALID_ERROR, entity, raw.getText());

        if (slop > 0)
            throw invalidRequest(SLOP_NOT_SUPPORTED_ERROR, entity, slop);
    }

    /**
     * Validates and returns the optional maxEdits argument of {@code fuzzy(term, maxEdits)}. Lucene's
     * {@code LevenshteinAutomata} supports distances up to 2, and a distance of 0 is a plain equality that should
     * be expressed as {@code =}, so only 1 and 2 are accepted. When absent, the default is 2, the same default as
     * Lucene's {@code FuzzyQuery}.
     */
    private int validateMaxEdits()
    {
        if (args.size() < 2)
            return AutomatonQueries.DEFAULT_FUZZY_EDIT_DISTANCE;

        Term.Raw raw = args.get(1);
        if (!(raw instanceof Constants.Literal))
            throw invalidRequest(MAX_EDITS_NOT_A_CONSTANT_ERROR, entity);

        int maxEdits;
        try
        {
            maxEdits = Integer.parseInt(raw.getText());
        }
        catch (NumberFormatException e)
        {
            throw invalidRequest(MAX_EDITS_INVALID_ERROR, entity, raw.getText());
        }

        if (maxEdits < 1 || maxEdits > 2)
            throw invalidRequest(MAX_EDITS_INVALID_ERROR, entity, raw.getText());

        return maxEdits;
    }

    @Override
    protected Restriction newAnalyzerMatchesRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        Term term = validate(table, boundNames);
        return new SingleColumnRestriction.AnalyzerMatchesRestriction(table.getExistingColumn(entity), term);
    }

    @Override
    protected Restriction newMatchAnyRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        Term term = validate(table, boundNames);
        return new SingleColumnRestriction.MatchAnyRestriction(table.getExistingColumn(entity), term);
    }

    @Override
    protected Restriction newPatternFunctionRestriction(TableMetadata table, VariableSpecifications boundNames, Operator operator)
    {
        // validate before validateMaxEdits so that arity problems are reported first
        Term term = validate(table, boundNames);
        int maxEdits = operator == Operator.FUZZY ? validateMaxEdits() : 0;
        return new SingleColumnRestriction.PatternFunctionRestriction(table.getExistingColumn(entity), operator, term, maxEdits);
    }

    @Override
    protected Restriction newPhraseRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        Term term = validate(table, boundNames);
        return new SingleColumnRestriction.PhraseRestriction(table.getExistingColumn(entity), term);
    }

    @Override
    protected Restriction newEQRestriction(TableMetadata table, VariableSpecifications boundNames, IndexHints indexHints)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Restriction newNEQRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Restriction newINRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Restriction newNotINRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Restriction newSliceRestriction(TableMetadata table, VariableSpecifications boundNames, Bound bound, boolean inclusive)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Restriction newContainsRestriction(TableMetadata table, VariableSpecifications boundNames, boolean isKey)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Restriction newNotContainsRestriction(TableMetadata table, VariableSpecifications boundNames, boolean isKey)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Restriction newIsNotRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Restriction newLikeRestriction(TableMetadata table, VariableSpecifications boundNames, Operator operator)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Restriction newAnnRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Restriction newBm25Restriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw invalidRequest("Unsupported operator for analyzer matching function relation: %s", this);
    }

    @Override
    protected Term toTerm(List<? extends ColumnSpecification> receivers,
                          Term.Raw raw,
                          String keyspace,
                          VariableSpecifications boundNames)
    {
        assert receivers.size() == 1;
        Term term = raw.prepare(keyspace, receivers.get(0));
        term.collectMarkerSpecification(boundNames);
        return term;
    }

    @Override
    public Relation renameIdentifier(ColumnIdentifier from, ColumnIdentifier to)
    {
        return entity.equals(from) ? new AnalyzerFunctionRelation(to, functionName, args) : this;
    }

    @Override
    public String toCQLString()
    {
        StringBuilder sb = new StringBuilder();
        sb.append(entity.toCQLString()).append(" : ").append(functionName).append('(');
        for (int i = 0; i < args.size(); i++)
        {
            if (i > 0)
                sb.append(", ");
            sb.append(args.get(i));
        }
        return sb.append(')').toString();
    }
}
