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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.index.json.ServerThread;
import org.apache.cassandra.index.sai.analyzer.filter.BuiltInAnalyzers;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares the tokens that each analyzer gives for a set of texts with those in a file, which are part of the format of
 * the index: with other ones a document that is indexed is not found again. A failure shows what differs. Each run
 * leaves the lines that this build prints in {@code build/test/json-index/tokens-1.0.txt}.
 * <p>
 * Once the format is frozen the file never changes.
 */
public class GoldenTokensTest
{
    private static final Path FILE = Paths.get("test/data/json-index/tokens-1.0.txt");
    /** The lines that this build prints, without the comments of {@link #FILE}. */
    private static final Path WRITTEN = Paths.get("build/test/json-index/tokens-1.0.txt");

    private static final Map<String, String> TEXTS = texts();
    private static final List<String> CHAINS = List.of(
    "{'tokenizer':{'name':'standard'},'filters':[{'name':'lowercase'},{'name':'porterstem'}]}",
    "{'tokenizer':{'name':'whitespace'},'filters':[{'name':'lowercase'},{'name':'asciifolding'}]}",
    "{'tokenizer':{'name':'standard'},'filters':[{'name':'lowercase'},{'name':'stop'}]}",
    "{'filters':[{'name':'lowercase'},{'name':'trim'}]}",
    "{'tokenizer':{'name':'whitespace','args':{'maxTokenLen':'8192'}},'filters':[{'name':'porterstem'}]}",
    "{'tokenizer':{'name':'ngram'}}",
    "{'tokenizer':{'name':'ngram','args':{'minGramSize':'2','maxGramSize':'3'}},'filters':[{'name':'lowercase'}]}",
    "{'tokenizer':{'name':'whitespace'},'filters':[{'name':'edgengram','args':{'minGramSize':'1','maxGramSize':'4'}}]}",
    "{'tokenizer':{'name':'standard'},'filters':[{'name':'shingle'}]}",
    "{'tokenizer':{'name':'letter'},'filters':[{'name':'uppercase'}]}",
    "{'tokenizer':{'name':'uax29urlemail'},'filters':[{'name':'cjkbigram'},{'name':'decimaldigit'}]}",
    "{'tokenizer':{'name':'whitespace'},'filters':[{'name':'worddelimitergraph'," +
    "'args':{'catenateAll':'1','preserveOriginal':'1'}},{'name':'flattengraph'}]}",
    "{'tokenizer':{'name':'standard'},'charFilters':[{'name':'cjkwidth'}]}");

    /**
     * The versions of Java that build this code but do not run it in production, with another version of Unicode than
     * the one that does. Every other one must give the tokens of the file.
     */
    private static final Set<Integer> OTHER_JAVA = Set.of(11, 17, 22);
    private static final String UNICODE = "letters by version of Unicode";

    private static Map<String, String> texts()
    {
        Map<String, String> texts = new LinkedHashMap<>();
        texts.put("empty", "");
        texts.put("only punctuation", " \t.,;!? ");
        texts.put("english", "The quick brown foxes weren't jumping over the lazy dog's kennels; they RAN.");
        texts.put("numbers and marks",
                  "Wi-Fi 2.5GHz, e-mail: a.b@example.com #42 1,000.50 C++ <b>bold</b> under_score");
        texts.put("accents",
                  "Les \u00e9l\u00e8ves fran\u00e7ais s'\u00e9merveillent; e\u0301tude, na\u00efve, \u0152uvre");
        texts.put("german", "Die Stra\u00dfen der gro\u00dfen H\u00e4user, \u00dcberm\u00fctig");
        texts.put("spanish", "Los ni\u00f1os corr\u00edan r\u00e1pidamente");
        texts.put("turkish", "\u0130stanbul'un I\u015f\u0131klar\u0131 KITAPLAR");
        texts.put("greek",
                  "\u039f\u03b9 \u03ac\u03bd\u03b8\u03c1\u03c9\u03c0\u03bf\u03b9 \u03a3\u03af\u03c3\u03c5\u03c6" +
                  "\u03bf\u03c2");
        texts.put("cyrillic",
                  "\u0411\u044b\u0441\u0442\u0440\u044b\u0435 \u043b\u0438\u0441\u0438\u0446\u044b \u0438 \u0441" +
                  "\u043e\u0431\u0430\u043a\u0438");
        texts.put("arabic",
                  "\u0627\u0644\u0643\u062a\u0628 \u0627\u0644\u062c\u062f\u064a\u062f\u0629 \u06a9\u062a\u0627" +
                  "\u0628\u200c\u0647\u0627");
        texts.put("devanagari", "\u0915\u093f\u0924\u093e\u092c\u0947\u0902 \u0932\u0921\u093c\u0915\u094b\u0902");
        texts.put("cjk", "\u4e2d\u6587\u5206\u8bcd \u30c6\u30b9\u30c8 \uff34\uff25\uff33\uff34 \ud55c\uad6d\uc5b4");
        texts.put("above the basic plane", "fox \ud83e\udd8a\ud83e\udd8a \ud801\udc00\ud801\udc01 dog");
        texts.put("a value twice", "fox, fox; fox");
        texts.put("thai", "\u0e2a\u0e27\u0e31\u0e2a\u0e14\u0e35\u0e0a\u0e32\u0e27\u0e42\u0e25\u0e01 \u0e51\u0e52");
        // of 256 characters and of 255: a stemmer leaves the first
        texts.put("long words", "a".repeat(253) + "ing " + "a".repeat(252) + "ing");
        // a capital letter and one without a case, of versions 11 to 17: the JVM says what is a letter, and its case
        texts.put(UNICODE, "\u1c90 \ua7c2 \ua7c7\u08be \ua7c0\ud801\udd70 \ud839\udcd0 \ud87a\udff0 " +
                           "\ua7cb\ud801\uddc0 \ua7ce\ud803\uded0");
        return texts;
    }

    @Test
    public void testTokens() throws Exception
    {
        Files.deleteIfExists(WRITTEN);
        List<String> lines = new ArrayList<>();
        ServerThread.run(() -> {
            for (BuiltInAnalyzers analyzer : BuiltInAnalyzers.values())
            {
                if (analyzer != BuiltInAnalyzers.THAI)
                    add(lines, analyzer.name().toLowerCase(Locale.ROOT));
            }
            for (String chain : CHAINS)
                add(lines, chain.replace('\'', '"'));
        });
        // for a diff when they differ
        Files.createDirectories(WRITTEN.getParent());
        Files.write(WRITTEN, lines, StandardCharsets.UTF_8);

        List<String> golden = new ArrayList<>();
        for (String line : Files.readAllLines(FILE, StandardCharsets.UTF_8))
        {
            if (!line.startsWith("#"))
                golden.add(line);
        }
        if (OTHER_JAVA.contains(Runtime.version().feature()))
        {
            lines.removeIf(line -> line.startsWith(UNICODE));
            golden.removeIf(line -> line.startsWith(UNICODE));
        }
        assertThat(lines).isEqualTo(golden);
    }

    private static void add(List<String> lines, String definition)
    {
        lines.add("== " + definition);
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex(definition);
        for (Map.Entry<String, String> text : TEXTS.entrySet())
        {
            StringBuilder line = new StringBuilder(text.getKey()).append(':');
            int end = LuceneTextAnalyzerTest.analyze(analyzer, text.getValue(), (term, increment, length) -> {
                line.append(' ').append(quote(new String(term.array(), StandardCharsets.UTF_8)))
                    .append('+').append(increment);
                return true;
            });
            lines.add(line.append(" end+").append(end).toString());
        }
    }

    /** With every character that is not ASCII as {@code \\uXXXX}, so that the file does not depend on a font. */
    private static String quote(String term)
    {
        StringBuilder quoted = new StringBuilder("\"");
        for (int i = 0; i < term.length(); i++)
        {
            char c = term.charAt(i);
            if (c < ' ' || c > '~' || c == '"' || c == '\\')
                quoted.append(String.format("\\u%04x", (int) c));
            else
                quoted.append(c);
        }
        return quoted.append('"').toString();
    }
}
