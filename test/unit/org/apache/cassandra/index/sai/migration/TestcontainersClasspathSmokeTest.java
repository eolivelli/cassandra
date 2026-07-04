/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.migration;

import org.junit.Test;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/**
 * Smoke test that the Testcontainers stack (testcontainers, docker-java, duct-tape, commons-compress) declared
 * in {@code .build/cassandra-build-deps-template.xml} is on the {@code ant test} classpath. Does NOT require a
 * Docker daemon — it only loads classes and constructs a (never started) container.
 */
public class TestcontainersClasspathSmokeTest
{
    @Test
    public void testcontainersStackOnClasspath() throws Exception
    {
        // transitive requirements of container startup, loaded explicitly so a missing jar fails loudly here
        assertNotNull(Class.forName("org.rnorth.ducttape.unreliables.Unreliables"));
        assertNotNull(Class.forName("org.apache.commons.compress.archivers.tar.TarArchiveInputStream"));
        assertNotNull(Class.forName("com.github.dockerjava.api.DockerClient"));
        assertNotNull(Class.forName("com.github.dockerjava.zerodep.ZerodepDockerHttpClient"));

        DockerImageName image = DockerImageName.parse(OpenSearchFixture.IMAGE);
        assertEquals("opensearchproject/opensearch", image.getUnversionedPart());
        assertEquals("3.6.0", image.getVersionPart());

        // constructing a container must not touch the Docker daemon
        try (GenericContainer<?> container = new GenericContainer<>(image))
        {
            assertNotNull(container);
        }
    }
}
