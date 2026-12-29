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

package org.apache.cassandra.index.json.status;

import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * What {@code nodetool json_index} asks of a node. It acts on this node only. A client that asks for something that
 * cannot be done gets an {@link IllegalArgumentException}. A table is named {@code <keyspace>.<table>}, as in the
 * schema.
 */
public interface JsonIndexOperationsMBean
{
    String MBEAN_NAME = "org.apache.cassandra.db:type=JsonIndex";

    /**
     * @param table null for every table with a JSON index
     * @return for each index what is known of it, by name, in the order to show it
     */
    List<Map<String, String>> status(@Nullable String table);

    /**
     * Refuses the index queries of the table on this node, then ends those that run: the coordinators ask other
     * replicas. The writes are indexed as before.
     *
     * @param table null for every table with a JSON index
     * @return what was done, a line for each table
     * @throws IllegalStateException when it failed for a table, with these lines: it was done for the others
     */
    List<String> disableReads(@Nullable String table);

    /**
     * Ends {@link #disableReads}, with the same parameter, result and failure.
     */
    List<String> enableReads(@Nullable String table);

    /**
     * @param setting null for all of them
     * @return for each setting of {@code json_index} in {@code cassandra.yaml} its {@code setting}, {@code value},
     * {@code origin} ({@code default}, {@code yaml} or {@code runtime}), {@code start_value} and {@code change}
     * ({@code runtime} or {@code restart}), and in {@code note} what else there is to know
     */
    List<Map<String, String>> settings(@Nullable String setting);

    /**
     * Changes a setting until the node stops.
     *
     * @param value as in {@code cassandra.yaml}
     * @return what changed
     */
    String setSetting(String setting, String value);

    /**
     * Puts back the value that the node started with.
     *
     * @return what changed
     */
    String resetSetting(String setting);
}
