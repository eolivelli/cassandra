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

package org.apache.cassandra.index.json.builds;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;

import static org.assertj.core.api.Assertions.assertThat;

public class TableBuildsTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testMaxReferencedBytes()
    {
        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        options.build_threads = 3;
        options.build_window_bytes = 100;
        assertThat(TableBuilds.maxReferencedBytes()).isEqualTo(300);
        // the greatest value that the setting takes
        options.build_window_bytes = Long.MAX_VALUE;
        assertThat(TableBuilds.maxReferencedBytes()).isEqualTo(Long.MAX_VALUE);
    }
}
