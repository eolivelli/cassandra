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
package org.apache.cassandra.index;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;

public class TargetParser
{
    // The optional third group captures a UDT field path suffix on collection targets, e.g. values(people).city
    // (opensearch-catchup W2-T7, nested-data stage N2). The greedy second group backtracks so that the closing
    // parenthesis matched is the last one in the string, keeping quoted column names containing ')' working.
    private static final Pattern TARGET_REGEX = Pattern.compile("^(keys|entries|values|full)\\((.+)\\)((?:\\..+)?)$");
    private static final Pattern TWO_QUOTES = Pattern.compile("\"\"");
    private static final String QUOTE = "\"";

    /**
     * The result of parsing the {@code "target"} option of an index: the indexed column, the index target type,
     * and an optional UDT field path (empty for regular whole-column targets).
     */
    public static final class ParsedTarget
    {
        public final ColumnMetadata column;
        public final IndexTarget.Type type;
        public final List<FieldIdentifier> path;

        public ParsedTarget(ColumnMetadata column, IndexTarget.Type type, List<FieldIdentifier> path)
        {
            this.column = column;
            this.type = type;
            this.path = path;
        }

        public boolean hasPath()
        {
            return !path.isEmpty();
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof ParsedTarget))
                return false;
            ParsedTarget that = (ParsedTarget) o;
            return Objects.equals(column, that.column) && type == that.type && Objects.equals(path, that.path);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(column, type, path);
        }

        @Override
        public String toString()
        {
            return column + "/" + type + (path.isEmpty() ? "" : "/" + path);
        }
    }

    public static ParsedTarget parse(TableMetadata metadata, IndexMetadata indexDef)
    {
        String target = indexDef.options.get("target");
        assert target != null : String.format("No target definition found for index %s", indexDef.name);
        ParsedTarget result = parse(metadata, target);
        if (result == null)
            throw new ConfigurationException(String.format("Unable to parse targets for index %s (%s)", indexDef.name, target));
        return result;
    }

    public static ParsedTarget parse(TableMetadata metadata, String target)
    {
        // if the regex matches then the target is in the form "keys(foo)", "entries(bar)" etc
        // if not, then it must be a simple column name (optionally followed by a UDT field path)
        // and implicitly its type is VALUES
        Matcher matcher = TARGET_REGEX.matcher(target);
        String columnName;
        IndexTarget.Type targetType;
        if (matcher.matches())
        {
            targetType = IndexTarget.Type.fromString(matcher.group(1));
            columnName = matcher.group(2);

            // A field path suffix on a collection target, e.g. values(people).city: the parentheses delimit the
            // column name exactly, and the remaining quote-aware '.'-separated segments form the field path into
            // the collection's element type (opensearch-catchup W2-T7, nested-data stage N2). If this
            // interpretation doesn't resolve, fall through to the historical whole-string column lookup below,
            // for backwards compatibility with quoted column names containing arbitrary characters.
            String pathSuffix = matcher.group(3);
            if (!pathSuffix.isEmpty())
            {
                ParsedTarget pathTarget = parseCollectionPathTarget(metadata, columnName, targetType, pathSuffix);
                if (pathTarget != null)
                    return pathTarget;

                // Pre-CQL (or oddly quoted) tables may legally have a column literally named e.g.
                // "values(m).city": when the path interpretation doesn't resolve, treat the whole target
                // string as a plain column name with the implicit VALUES target type, like the
                // non-matching case below.
                columnName = target;
                targetType = IndexTarget.Type.VALUES;
            }
        }
        else
        {
            columnName = target;
            targetType = IndexTarget.Type.VALUES;
        }

        // First try the whole string as a column name. This must take precedence over any field-path
        // interpretation for backwards compatibility: quoted column names may legally contain dots.
        ColumnMetadata cd = findColumn(metadata, columnName);
        if (cd != null)
            return new ParsedTarget(cd, targetType, Collections.emptyList());

        // Otherwise, attempt to interpret the target as a UDT field path: split the string into quote-aware
        // '.'-separated segments and find the longest prefix naming an existing column; the remaining segments
        // form the field path into that column's (UDT) type.
        List<String> segments = splitQuoteAware(columnName);
        if (segments == null || segments.size() < 2)
            return null;

        for (int prefixLength = segments.size() - 1; prefixLength >= 1; prefixLength--)
        {
            ColumnMetadata column = findColumn(metadata, String.join(".", segments.subList(0, prefixLength)));
            if (column == null)
                continue;

            List<FieldIdentifier> path = new ArrayList<>(segments.size() - prefixLength);
            for (String segment : segments.subList(prefixLength, segments.size()))
                path.add(FieldIdentifier.forQuoted(unquote(segment)));

            try
            {
                // validate that the path resolves against the column type
                IndexTarget.resolvePathType(column.type, path, column.name);
            }
            catch (InvalidRequestException e)
            {
                continue;
            }

            return new ParsedTarget(column, targetType, Collections.unmodifiableList(path));
        }

        return null;
    }

    /**
     * Attempts to interpret a {@code type(column)} target followed by a {@code .}-prefixed suffix as a field path
     * into the collection column's element type ({@code values(people).city}, stage N2 of nested-data support),
     * returning {@code null} if the column doesn't exist or the path doesn't resolve.
     */
    private static ParsedTarget parseCollectionPathTarget(TableMetadata metadata,
                                                          String columnName,
                                                          IndexTarget.Type targetType,
                                                          String pathSuffix)
    {
        ColumnMetadata column = findColumn(metadata, columnName);
        if (column == null)
            return null;

        List<String> segments = splitQuoteAware(pathSuffix.substring(1));
        if (segments == null || segments.isEmpty())
            return null;

        List<FieldIdentifier> path = new ArrayList<>(segments.size());
        for (String segment : segments)
            path.add(FieldIdentifier.forQuoted(unquote(segment)));

        try
        {
            // validate that the path resolves against the target's path root (the element type for
            // values() targets on collections)
            IndexTarget.resolvePathType(IndexTarget.pathRootType(column.type, targetType), path, column.name);
        }
        catch (InvalidRequestException e)
        {
            return null;
        }

        return new ParsedTarget(column, targetType, Collections.unmodifiableList(path));
    }

    /**
     * Looks up a column by its (possibly quoted) CQL name.
     */
    private static ColumnMetadata findColumn(TableMetadata metadata, String columnName)
    {
        String unquoted = unquote(columnName);

        // if it's not a CQL table, we can't assume that the column name is utf8, so
        // in that case we have to do a linear scan of the cfm's columns to get the matching one.
        // After dropping compact storage (see CASSANDRA-10857), we can't distinguish between the
        // former compact/thrift table, so we have to fall back to linear scan in both cases.
        ColumnMetadata cd = metadata.getColumn(new ColumnIdentifier(unquoted, true));
        if (cd != null)
            return cd;

        for (ColumnMetadata column : metadata.columns())
            if (column.name.toString().equals(unquoted))
                return column;

        return null;
    }

    /**
     * In the case of a quoted name the name in the target string will be enclosed in quotes, which we need
     * to unwrap. It may also include quote characters internally, escaped like so: {@code abc"def -> abc""def}.
     * Because the target string is stored in a CQL compatible form, we need to un-escape any such quotes to get
     * the actual name.
     */
    private static String unquote(String name)
    {
        if (!name.startsWith(QUOTE))
            return name;
        String unquoted = StringUtils.substring(StringUtils.substring(name, 1), 0, -1);
        return TWO_QUOTES.matcher(unquoted).replaceAll(QUOTE);
    }

    /**
     * Splits a stored target string of the form {@code col.f1."f.2".f3} into its '.'-separated segments,
     * ignoring dots inside quoted identifiers. Segments are returned in their original (still quoted/escaped)
     * form so that joining a prefix with '.' reproduces the original substring.
     *
     * @return the segments, or {@code null} if the string contains unbalanced quotes
     */
    private static List<String> splitQuoteAware(String target)
    {
        List<String> segments = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        for (int i = 0; i < target.length(); i++)
        {
            char c = target.charAt(i);
            if (c == '"')
            {
                if (inQuotes && i + 1 < target.length() && target.charAt(i + 1) == '"')
                {
                    current.append("\"\"");
                    i++;
                }
                else
                {
                    inQuotes = !inQuotes;
                    current.append(c);
                }
            }
            else if (c == '.' && !inQuotes)
            {
                segments.add(current.toString());
                current.setLength(0);
            }
            else
            {
                current.append(c);
            }
        }
        if (inQuotes)
            return null;
        segments.add(current.toString());
        return segments;
    }
}
