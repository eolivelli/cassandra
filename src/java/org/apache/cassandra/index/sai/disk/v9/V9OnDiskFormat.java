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

package org.apache.cassandra.index.sai.disk.v9;

import org.apache.cassandra.index.sai.disk.v8.V8OnDiskFormat;

/**
 * On-disk format for {@code Version.GA}.
 * <p>
 * This is the shared format bump for the SAI-vs-OpenSearch parity workstreams (see {@code docs/sai-parity/}):
 * index-assisted aggregations ({@code IndexComponentType.COLUMN_VALUES}), phrase queries
 * ({@code IndexComponentType.POSITIONS}) and nested data. It intentionally adds NO new per-index components by
 * default: the feature tasks will add conditional (per-index-config) writing of the new components on top of this
 * scaffolding, so that all three workstreams share a single version bump.
 */
public class V9OnDiskFormat extends V8OnDiskFormat
{
    public static final V9OnDiskFormat instance = new V9OnDiskFormat();
}
