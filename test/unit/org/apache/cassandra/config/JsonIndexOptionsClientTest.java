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

package org.apache.cassandra.config;

import java.util.Map;

import org.junit.Test;

import org.yaml.snakeyaml.introspector.Property;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * In a class of its own because {@code clientInitialization} happens once per JVM.
 */
public class JsonIndexOptionsClientTest
{
    @Test
    public void defaultsAreAppliedInClientMode()
    {
        DatabaseDescriptor.clientInitialization();
        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        for (Map.Entry<String, Property> entry : Properties.defaultLoader().getProperties(JsonIndexOptions.class).entrySet())
        {
            // its default is different for each data directory
            if (!entry.getKey().equals("min_free_space"))
                assertThat(entry.getValue().get(options)).as(entry.getKey()).isNotNull();
        }
        options.validate();
    }
}
