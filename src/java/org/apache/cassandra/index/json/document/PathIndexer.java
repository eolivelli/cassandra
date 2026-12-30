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

package org.apache.cassandra.index.json.document;

import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.model.ParsedDocument;

/**
 * Finds what the indexes on single paths add to a document. It is given the parsed document, so that a text is parsed
 * once, and it is not called for a text that is not valid or not parsed to the end: no vector is stored for one.
 */
public interface PathIndexer
{
    /** For a table without such indexes. */
    PathIndexer NONE = (key, document) -> PathIndexValues.NONE;

    /**
     * @param key for the log
     */
    PathIndexValues valuesOf(DocumentKey key, ParsedDocument document);
}
