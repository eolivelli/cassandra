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

package org.apache.cassandra.index.json.lifecycle;

import java.util.HashMap;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.json.journal.IndexDefinition;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Indexes;
import org.apache.cassandra.schema.TableMetadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

public class TableIndexesTest
{
    private static final String NONCE = "0123456789abcdef0123456789abcdef";

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    static IndexMetadata index(String name, String... namesAndValues)
    {
        Map<String, String> options = new HashMap<>();
        options.put("class_name", TableIndexes.JSON_INDEX_CLASS);
        options.put("target", "doc");
        options.put("nonce", NONCE);
        for (int i = 0; i < namesAndValues.length; i += 2)
            options.put(namesAndValues[i], namesAndValues[i + 1]);
        return IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, options);
    }

    static TableMetadata table(IndexMetadata... indexes)
    {
        return TableMetadata.builder("ks", "t")
                            .addPartitionKeyColumn("k", Int32Type.instance)
                            .addRegularColumn("doc", UTF8Type.instance)
                            .indexes(Indexes.of(indexes))
                            .build();
    }

    /** @return the two indexes, the one with the lower id first */
    private static IndexMetadata[] byId(IndexMetadata a, IndexMetadata b)
    {
        return a.id.compareTo(b.id) < 0 ? new IndexMetadata[]{ a, b } : new IndexMetadata[]{ b, a };
    }

    @Test
    public void testNoIndex()
    {
        TableIndexes indexes = TableIndexes.of(table());
        assertThat(indexes.hasDocumentIndex()).isFalse();
        assertThat(indexes.documentIndex()).isNull();
        assertThat(indexes.pathIndexes()).isEmpty();
        assertThat(indexes.sortPaths()).isEmpty();
        assertThat(indexes.vectorPaths()).isEmpty();
        assertThat(indexes.definitionsBytes()).isZero();
        assertThat(indexes.documentLimits().maxDocumentBytes)
        .isEqualTo(DocumentLimits.builder().build().maxDocumentBytes);
    }

    @Test
    public void testLowestIdIsTheDocumentIndex()
    {
        IndexMetadata[] documents = byId(index("first", "max_document_bytes", "5000"),
                                         index("second", "max_document_bytes", "6000"));
        TableIndexes indexes = TableIndexes.of(table(documents[1], documents[0]));
        assertThat(indexes.documentIndex()).isEqualTo(documents[0]);
        assertThat(indexes.documentLimits().maxDocumentBytes)
        .isEqualTo(Integer.parseInt(documents[0].options.get("max_document_bytes")));
        assertThat(indexes.options(documents[1]).isDocumentIndex()).isTrue();
        assertThat(indexes.pathIndexes()).isEmpty();

        // with the index being created
        IndexMetadata path = index("p", "path", "a", "sortable", "true");
        TableIndexes with = TableIndexes.with(table(documents[0]), path);
        assertThat(with.pathIndexes()).containsExactly(path);
        assertThat(TableIndexes.of(table(documents[0])).pathIndexes()).isEmpty();
    }

    @Test
    public void testSortAndVectorPaths()
    {
        IndexMetadata[] paths = byId(index("p1", "path", "a&.b", "dimension", "3"),
                                     index("p2", "path", "a&.b", "sortable", "true"));
        IndexMetadata document = index("d", "sort_paths", "s, a&.b");
        TableIndexes indexes = TableIndexes.of(table(document, paths[0], paths[1]));

        // of the three indexes that want the path, the lowest id keeps it
        IndexMetadata owner = document;
        for (IndexMetadata path : paths)
        {
            if (path.id.compareTo(owner.id) < 0)
                owner = path;
        }
        assertThat(indexes.sortPaths()).containsEntry("s", document);
        if (owner.options.containsKey("dimension"))
        {
            assertThat(indexes.vectorPaths()).containsEntry("a&.b", owner);
            assertThat(indexes.sortPaths()).doesNotContainKey("a&.b");
            assertThat(indexes.vectorPathTree().child("a.b").isPath()).isTrue();
        }
        else
        {
            assertThat(indexes.sortPaths()).containsEntry("a&.b", owner);
            assertThat(indexes.vectorPaths()).isEmpty();
            assertThat(indexes.vectorPathTree().child("a.b")).isNull();
        }
    }

    /** In the form of the expressions, where a comma needs no escape. */
    @Test
    public void testNoncesOfTheSortPaths()
    {
        String other = "ffeeddccbbaa99887766554433221100";
        TableIndexes indexes = TableIndexes.of(table(index("d", "sort_paths", "s.t, a&.b, c&,d"),
                                                     index("p", "path", "e&,f", "sortable", "true", "nonce", other)));
        assertThat(indexes.sortPathNonces()).containsOnly(entry("s.t", NONCE), entry("a&.b", NONCE),
                                                          entry("c,d", NONCE), entry("e,f", other));
        assertThat(TableIndexes.of(table()).sortPathNonces()).isEmpty();
    }

    @Test
    public void testVectorPathWinsOverAHigherSortableIndex()
    {
        IndexMetadata[] paths = byId(index("v", "path", "x.y", "dimension", "3"),
                                     index("s", "path", "x.y", "sortable", "true"));
        TableIndexes indexes = TableIndexes.of(table(paths[0], paths[1]));
        if (paths[0].options.containsKey("dimension"))
        {
            assertThat(indexes.vectorPaths()).containsOnlyKeys("x.y");
            assertThat(indexes.sortPaths()).isEmpty();
            assertThat(indexes.vectorPathTree().child("x").child("y").isPath()).isTrue();
        }
        else
        {
            assertThat(indexes.sortPaths()).containsOnlyKeys("x.y");
            assertThat(indexes.vectorPaths()).isEmpty();
        }
    }

    @Test
    public void testIndexesWithAnAnalyzer()
    {
        IndexMetadata document = index("d");
        String[] nonces = { "ffeeddccbbaa99887766554433221100", "eeffddccbbaa99887766554433221100" };
        IndexMetadata[] texts = byId(index("t1", "path", "a, b.*", "index_analyzer", "standard", "nonce", nonces[0]),
                                     index("t2", "path", "b.c, x", "index_analyzer", "english", "nonce", nonces[1]));
        // not on a value of the others; a sortable index shares its path with an analyzer
        IndexMetadata apart = index("t3", "path", "b.c.d", "index_analyzer", "standard");
        IndexMetadata sortable = index("s", "path", "b.c", "sortable", "true");
        TableMetadata table = table(document, texts[1], texts[0], apart, sortable);
        TableIndexes indexes = TableIndexes.of(table);
        assertThat(indexes.textIndexes()).containsExactlyInAnyOrder(texts[0], apart);
        assertThat(indexes.textIndexWithPathOf(texts[1])).isEqualTo(texts[0]);
        assertThat(indexes.textIndexWithPathOf(texts[0])).isNull();
        assertThat(indexes.sortPaths()).containsOnlyKeys("b.c");

        assertThat(IndexView.of(table, texts[0]).failure()).isNull();
        assertThat(IndexView.of(table, texts[0]).addsFields()).isTrue();
        IndexView lost = IndexView.of(table, texts[1]);
        assertThat(lost.addsFields()).isFalse();
        assertThat(lost.failure()).isEqualTo("The index " + texts[0].name + " of the table analyzes a value of the " +
                                             "paths '" + texts[1].options.get("path") + "' already: drop this index");
        IndexView documents = IndexView.of(table, document);
        assertThat(documents.textIndexes().all()).hasSize(2);
        assertThat(documents.pathIndexes(table))
        .containsOnly(entry(texts[0].name, texts[0].options.get("nonce")), entry("t3", NONCE), entry("s", NONCE));
    }

    /** As after a downgrade, or when it comes from another node. */
    @Test
    public void testAnalyzerThatCannotBeMade()
    {
        IndexMetadata document = index("d");
        IndexMetadata unknown = index("t", "path", "a", "index_analyzer", "of_a_later_release");
        IndexMetadata known = index("other", "path", "b", "index_analyzer", "standard",
                                    "nonce", "ffeeddccbbaa99887766554433221100");
        TableMetadata table = table(document, unknown, known);
        IndexView view = IndexView.of(table, unknown);
        assertThat(view.addsFields()).isFalse();
        assertThat(view.failure()).startsWith("The analyzers of the index cannot be made: The option index_analyzer " +
                                              "is not valid");
        IndexView documents = IndexView.of(table, document);
        assertThat(documents.failure()).isNull();
        assertThat(documents.textIndexes().all()).hasSize(1);
        assertThat(documents.pathIndexes(table)).containsOnlyKeys("other");
    }

    @Test
    public void testUnreadableAndOtherIndexes()
    {
        IndexMetadata unreadable = index("bad", "nonce", "nope");
        IndexMetadata other = IndexMetadata.fromSchemaMetadata("sai", IndexMetadata.Kind.CUSTOM,
                                                               Map.of("class_name", "StorageAttachedIndex",
                                                                      "target", "doc"));
        IndexMetadata document = index("d");
        TableIndexes indexes = TableIndexes.of(table(unreadable, other, document));
        assertThat(indexes.documentIndex()).isEqualTo(document);
        assertThat(indexes.unreadable(unreadable))
        .isEqualTo("The option nonce must be 32 lower-case hexadecimal digits");
        assertThat(indexes.unreadable(document)).isNull();
        assertThat(indexes.options(unreadable)).isNull();
        assertThat(indexes.options(other)).isNull();
        assertThat(TableIndexes.isJsonIndex(other)).isFalse();
        assertThat(TableIndexes.isJsonIndex(document)).isTrue();

        // the definitions of every JSON index count, as the journal writes them
        assertThat(indexes.definitionsBytes())
        .isEqualTo(IndexDefinition.serializedSize(unreadable.name, unreadable.options)
                   + IndexDefinition.serializedSize(document.name, document.options));
    }

    @Test
    public void testIndexWithoutATarget()
    {
        IndexMetadata withTarget = index("i");
        Map<String, String> options = new HashMap<>(withTarget.options);
        options.remove("target");
        IndexMetadata withoutTarget = IndexMetadata.fromSchemaMetadata("i", IndexMetadata.Kind.CUSTOM, options);
        IndexView view = IndexView.of(table(withoutTarget), withoutTarget);
        assertThat(view.role()).isEqualTo(IndexView.Role.UNREADABLE);
        assertThat(view.failure()).isEqualTo("The options of the index cannot be read: the target null names no " +
                                             "column of the table");

        IndexMetadata unknownColumn = index("j", "target", "missing");
        assertThat(IndexView.of(table(unknownColumn), unknownColumn).failure())
        .isEqualTo("The options of the index cannot be read: the target missing names no column of the table");
    }

    @Test
    public void testIndexWithoutANonce()
    {
        Map<String, String> options = new HashMap<>(index("i").options);
        options.remove("nonce");
        IndexMetadata withoutNonce = IndexMetadata.fromSchemaMetadata("i", IndexMetadata.Kind.CUSTOM, options);
        IndexView view = IndexView.of(table(withoutNonce), withoutNonce);
        assertThat(view.role()).isEqualTo(IndexView.Role.UNREADABLE);
        assertThat(view.nonce()).isNull();
        assertThat(view.failure())
        .isEqualTo("The options of the index cannot be read: A JSON index must have the option nonce");
        assertThat(TableIndexes.of(table(withoutNonce)).hasDocumentIndex()).isFalse();
    }

    @Test
    public void testAliasIsAJsonIndex()
    {
        IndexMetadata alias = IndexMetadata.fromSchemaMetadata("d", IndexMetadata.Kind.CUSTOM,
                                                               Map.of("class_name", "JsonIndex", "target", "doc",
                                                                      "nonce", NONCE));
        assertThat(TableIndexes.isJsonIndex(alias)).isTrue();
        assertThat(TableIndexes.of(table(alias)).hasDocumentIndex()).isTrue();
    }
}
