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

import java.util.Collections;
import java.util.Set;
import java.util.TreeSet;

import com.google.common.base.Splitter;

/**
 * What the definition of an analyzer names: a built-in analyzer, or the parts of a chain. A setting of the node for each
 * kind lists the names that a new index can use, out of those that are {@link #supported}.
 */
public enum AnalyzerKind
{
    ANALYZER("analyzer", "allowed_analyzers", LuceneTextAnalyzer.builtInNames()),
    TOKENIZER("tokenizer", "allowed_tokenizers", AnalyzerParts.tokenizers()),
    TOKEN_FILTER("token filter", "allowed_token_filters", AnalyzerParts.filters()),
    CHAR_FILTER("char filter", "allowed_char_filters", AnalyzerParts.charFilters());

    private static final Splitter NAMES = Splitter.on(',').trimResults().omitEmptyStrings();

    private final String description;
    private final String setting;
    private final Set<String> supported;

    AnalyzerKind(String description, String setting, Set<String> supported)
    {
        this.description = description;
        this.setting = setting;
        this.supported = ignoringCase(supported);
    }

    /** @return the name for the errors */
    public String description()
    {
        return description;
    }

    /** @return the name of the setting, in the section {@code json_index} */
    public String setting()
    {
        return setting;
    }

    /** @return the names that this release has, which a look-up finds in any case */
    public Set<String> supported()
    {
        return supported;
    }

    /**
     * @param list names with commas between them
     * @return the names, which a look-up finds in any case
     */
    public static Set<String> names(String list)
    {
        return ignoringCase(NAMES.splitToList(list));
    }

    private static Set<String> ignoringCase(Iterable<String> names)
    {
        Set<String> set = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (String name : names)
            set.add(name);
        return Collections.unmodifiableSet(set);
    }
}
