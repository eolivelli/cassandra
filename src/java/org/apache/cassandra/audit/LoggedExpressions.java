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

package org.apache.cassandra.audit;

import java.util.concurrent.TimeUnit;

import javax.annotation.Nullable;

import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.Constants;
import org.apache.cassandra.cql3.restrictions.CustomIndexExpression;
import org.apache.cassandra.cql3.restrictions.ExternalRestriction;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * Cuts the long values of the custom index expressions in the text of a statement, for an index that asks for it
 * ({@link Index#loggedExpressionMaxBytes()}).
 * <p>
 * A parsed statement does not know where its values are in its text, so the literal is searched there as CQL can write
 * it, between quotes or between {@code $$}, and cut wherever it is, also where another part of the statement repeats
 * it. A value that is not a plain string literal stays as it is written: a call of a function, a cast, or a bind
 * marker, which has no value in the text.
 */
final class LoggedExpressions
{
    private static final NoSpamLogger noSpam1m =
        NoSpamLogger.getLogger(LoggerFactory.getLogger(LoggedExpressions.class), 1, TimeUnit.MINUTES);

    private static final String CUT = "...";

    private LoggedExpressions()
    {
    }

    /**
     * @param statement null when the text did not parse or was not valid: it is then returned whole
     * @param text of the statement, null when it is not known
     * @return the text to log, whole when an index fails to answer: the request must not lose its entry
     */
    static String cut(@Nullable CQLStatement statement, @Nullable String text)
    {
        if (text == null || !(statement instanceof SelectStatement))
            return text;

        SelectStatement select = (SelectStatement) statement;
        StatementRestrictions restrictions = select.getRestrictions();
        if (!restrictions.hasExternalRestrictions())
            return text;

        try
        {
            return cut(select, restrictions, text);
        }
        catch (RuntimeException e)
        {
            noSpam1m.warn("The custom index expression of a statement on {} is logged whole", select.table, e);
            return text;
        }
    }

    private static String cut(SelectStatement select, StatementRestrictions restrictions, String text)
    {
        for (ExternalRestriction restriction : restrictions.filterRestrictions().getExternalExpressions())
        {
            if (restriction instanceof CustomIndexExpression)
                text = cut(select, (CustomIndexExpression) restriction, text);
        }
        for (StatementRestrictions child : restrictions.children())
            text = cut(select, child, text);
        return text;
    }

    private static String cut(SelectStatement select, CustomIndexExpression expression, String text)
    {
        if (!(expression.valueRaw instanceof Constants.Literal))
            return text;

        ColumnFamilyStore table = ColumnFamilyStore.getIfExists(select.table.id);
        Index index = table == null ? null : table.indexManager.getIndexByName(expression.targetIndex.getName());
        if (index == null)
            return text;

        String value = ((Constants.Literal) expression.valueRaw).getRawText();
        int length = prefixLength(value, index.loggedExpressionMaxBytes());
        if (length == value.length())
            return text;

        String prefix = value.substring(0, length) + CUT;
        return text.replace(quote(value), quote(prefix))
                   .replace("$$" + value + "$$", "$$" + prefix + "$$");
    }

    private static String quote(String value)
    {
        return '\'' + value.replace("'", "''") + '\'';
    }

    /**
     * @return the length of the longest prefix whose UTF-8 encoding has at most {@code maxBytes} bytes, without
     * splitting a character
     */
    private static int prefixLength(String value, int maxBytes)
    {
        // a char is at most 3 bytes in UTF-8, and a surrogate pair 4
        if (value.length() <= maxBytes / 3)
            return value.length();

        int bytes = 0;
        int length = 0;
        while (length < value.length())
        {
            int character = value.codePointAt(length);
            int size = character < 0x80 ? 1 : character < 0x800 ? 2 : character < 0x10000 ? 3 : 4;
            if (size > maxBytes - bytes)
                return length;
            bytes += size;
            length += Character.charCount(character);
        }
        return length;
    }
}
