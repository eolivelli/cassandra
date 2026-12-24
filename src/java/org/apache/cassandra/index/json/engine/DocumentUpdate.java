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

import java.util.Objects;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

/**
 * A change of the document of one key. The caller has already decided that the change wins over the stored version.
 */
public final class DocumentUpdate
{
    public enum Kind
    {
        /** The document takes the place of the one the key has, if any. */
        REPLACE,

        /**
         * As {@link #REPLACE}, and the vector fields of the document that the key has in the view of the last refresh
         * are kept, a tombstone included. For each vector index of which it has the vector id, the id and the hash, or
         * its absence, are copied unchanged, and those of the new document are ignored. For any other vector index, and
         * when the view has no document for the key, the new document keeps the fields it was given.
         * <p>
         * The engine does not look at the changes made since that refresh. When the key was replaced or removed since
         * then, the caller has the values of its last document and gives them with a {@link #REPLACE}. It can forget
         * them when the refresh that shows the document has returned. When the only updates since then are of this kind
         * the view still has the values, and they are copied from it again.
         * <p>
         * After {@link ShardEngine#deleteTokens}, {@link ShardEngine#deleteAll} and {@link ShardEngine#addShards} the
         * caller cannot know which keys were changed: a refresh comes before the next update of this kind. A document
         * removed by {@link ShardEngine#deleteMatching} since the last refresh still counts as the one of the view.
         */
        REPLACE_KEEPING_VECTORS,

        /** The document of the key is removed and nothing takes its place. */
        REMOVE,

        /**
         * The document is added for a key that has none, a tombstone included: the caller has looked the key up after
         * its last change and found nothing. The engine does not look for a document to replace, which saves the cost
         * of a replacement at the next refresh. A key that has a document then has two, and lookups and searches give
         * wrong results. The documents that {@link ShardEngine#addShards} adds are not in the view until the next
         * refresh: a refresh comes before the next update of this kind.
         */
        ADD
    }

    private final Kind kind;
    private final DocumentKey key;
    @Nullable
    private final DocumentDescription document;

    private DocumentUpdate(Kind kind, DocumentKey key, @Nullable DocumentDescription document)
    {
        this.kind = kind;
        this.key = Preconditions.checkNotNull(key);
        this.document = document;
    }

    public static DocumentUpdate replace(DocumentDescription document)
    {
        return new DocumentUpdate(Kind.REPLACE, document.key(), document);
    }

    /**
     * The update that turns a document into a placeholder.
     */
    public static DocumentUpdate replaceKeepingVectors(DocumentDescription document)
    {
        return new DocumentUpdate(Kind.REPLACE_KEEPING_VECTORS, document.key(), document);
    }

    /**
     * @see Kind#ADD
     */
    public static DocumentUpdate add(DocumentDescription document)
    {
        return new DocumentUpdate(Kind.ADD, document.key(), document);
    }

    public static DocumentUpdate remove(DocumentKey key)
    {
        return new DocumentUpdate(Kind.REMOVE, key, null);
    }

    public Kind kind()
    {
        return kind;
    }

    public DocumentKey key()
    {
        return key;
    }

    /**
     * @return the new document, null for {@link Kind#REMOVE}
     */
    @Nullable
    public DocumentDescription document()
    {
        return document;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof DocumentUpdate
               && kind == ((DocumentUpdate) other).kind
               && key.equals(((DocumentUpdate) other).key)
               && Objects.equals(document, ((DocumentUpdate) other).document);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(kind, key, document);
    }

    @Override
    public String toString()
    {
        return kind + " " + (document == null ? key : document);
    }
}
