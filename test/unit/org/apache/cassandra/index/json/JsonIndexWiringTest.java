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

package org.apache.cassandra.index.json;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.index.Index;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The wiring classes forward every method of {@link Index} and {@link Index.Group}: none is left to a default of the
 * interface, which could change under them.
 */
public class JsonIndexWiringTest
{
    @Test
    public void testEveryMethodIsDeclared()
    {
        assertThat(undeclared(Index.class, JsonIndex.class)).isEmpty();
        assertThat(undeclared(Index.Group.class, JsonIndexGroup.class)).isEmpty();
    }

    /**
     * The index manager and the statements find these by reflection and silently skip a method whose signature does not
     * match, which would skip every rule of the index.
     */
    @Test
    public void testReflectiveMethods() throws NoSuchMethodException
    {
        assertStatic(Map.class, "completeOptions", Map.class, List.class, TableMetadata.class);
        assertStatic(boolean.class, "sameDefinition", Map.class, Map.class);
        assertStatic(void.class, "validateStatement", KeyspaceMetadata.class, TableMetadata.class, IndexMetadata.class,
                     ClientState.class);
        assertStatic(Map.class, "validateOptions", Map.class, TableMetadata.class);
    }

    private static void assertStatic(Class<?> returned, String name, Class<?>... parameters)
    throws NoSuchMethodException
    {
        Method method = JsonIndex.class.getDeclaredMethod(name, parameters);
        assertThat(Modifier.isStatic(method.getModifiers())).isTrue();
        assertThat(Modifier.isPublic(method.getModifiers())).isTrue();
        assertThat(method.getReturnType()).isEqualTo(returned);
    }

    private static List<String> undeclared(Class<?> api, Class<?> implementation)
    {
        List<String> missing = new ArrayList<>();
        for (Method method : api.getMethods())
        {
            if (Modifier.isStatic(method.getModifiers()) || method.getDeclaringClass() == Object.class)
                continue;
            try
            {
                implementation.getDeclaredMethod(method.getName(), method.getParameterTypes());
            }
            catch (NoSuchMethodException e)
            {
                missing.add(method.toString());
            }
        }
        return missing;
    }
}
