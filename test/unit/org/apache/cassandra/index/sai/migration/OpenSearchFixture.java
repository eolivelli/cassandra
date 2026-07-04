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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Set;
import java.util.TreeSet;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * A real OpenSearch instance for the OpenSearch → Cassandra migration parity tests
 * (see {@code docs/sai-parity/MIGRATION.md}), plus a dependency-light REST helper over
 * {@link java.net.http.HttpClient} + Jackson.
 *
 * <p>Lifecycle: Testcontainers "singleton container" pattern — the container is started lazily by the first
 * {@link #instance()} call, is shared by every test class in the JVM, and is stopped by a JVM shutdown hook
 * (Testcontainers' Ryuk reaper is a second line of defence). The image is pinned to
 * {@value #IMAGE}; it must already be present in the local Docker daemon.
 *
 * <p>The security plugin is disabled ({@code DISABLE_SECURITY_PLUGIN=true} +
 * {@code DISABLE_INSTALL_DEMO_CONFIG=true}, the toggles understood by the official OpenSearch 2.x/3.x images'
 * entrypoint), so the container exposes plain HTTP on port 9200.
 */
public final class OpenSearchFixture
{
    public static final String IMAGE = "opensearchproject/opensearch:3.6.0";

    static
    {
        // docker-java 3.4.0 defaults to Docker API 1.32, which Docker Engine >= 29 rejects ("client version
        // 1.32 is too old. Minimum supported API version is 1.44"). docker-java's DefaultDockerClientConfig
        // honours the 'api.version' system property, so pin a supported version unless the user overrode it.
        if (System.getProperty("api.version") == null && System.getenv("DOCKER_API_VERSION") == null)
            System.setProperty("api.version", "1.44");
    }

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static volatile OpenSearchFixture instance;

    private final GenericContainer<?> container;
    private final HttpClient http;
    private final String baseUrl;

    /** Starts the shared container on first use; subsequent calls (any test class, same JVM) reuse it. */
    public static OpenSearchFixture instance()
    {
        OpenSearchFixture local = instance;
        if (local == null)
        {
            synchronized (OpenSearchFixture.class)
            {
                local = instance;
                if (local == null)
                    instance = local = new OpenSearchFixture();
            }
        }
        return local;
    }

    private OpenSearchFixture()
    {
        long startNanos = System.nanoTime();
        container = new GenericContainer<>(DockerImageName.parse(IMAGE))
                    .withEnv("discovery.type", "single-node")
                    .withEnv("DISABLE_INSTALL_DEMO_CONFIG", "true")
                    .withEnv("DISABLE_SECURITY_PLUGIN", "true")
                    .withEnv("OPENSEARCH_JAVA_OPTS", "-Xms512m -Xmx512m")
                    .withExposedPorts(9200)
                    .waitingFor(Wait.forHttp("/").forPort(9200).forStatusCode(200))
                    .withStartupTimeout(Duration.ofMinutes(3));
        container.start();
        Runtime.getRuntime().addShutdownHook(new Thread(container::stop, "opensearch-fixture-shutdown"));
        baseUrl = "http://" + container.getHost() + ':' + container.getMappedPort(9200);
        http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        System.out.println(String.format("OpenSearchFixture: %s ready at %s in %d ms",
                                         IMAGE, baseUrl, (System.nanoTime() - startNanos) / 1_000_000));
    }

    public String baseUrl()
    {
        return baseUrl;
    }

    // ------------------------------------------------------------------------------------------------
    // REST helpers
    // ------------------------------------------------------------------------------------------------

    /** {@code PUT /<index>} with settings+mappings JSON. */
    public JsonNode createIndex(String index, String settingsAndMappingsJson)
    {
        return request("PUT", '/' + index, settingsAndMappingsJson);
    }

    /** {@code PUT /<index>/_doc/<id>?refresh=true} — the document is searchable when this returns. */
    public JsonNode indexDoc(String index, String id, String docJson)
    {
        return request("PUT", '/' + index + "/_doc/" + id + "?refresh=true", docJson);
    }

    /** {@code POST /<index>/_bulk?refresh=true} with an NDJSON body (must end with a newline). */
    public JsonNode bulk(String index, String ndjson)
    {
        JsonNode response = request("POST", '/' + index + "/_bulk?refresh=true", ndjson);
        if (response.path("errors").asBoolean(false))
            throw new AssertionError("bulk indexing reported errors: " + response);
        return response;
    }

    /** {@code POST /<index>/_search} returning the full response tree (hits, aggregations, ...). */
    public JsonNode search(String index, String queryJson)
    {
        return request("POST", '/' + index + "/_search", queryJson);
    }

    /** {@link #search} + {@link #hitIds}: the sorted set of matching {@code _id}s. */
    public Set<String> searchIds(String index, String queryJson)
    {
        return hitIds(search(index, queryJson));
    }

    /** {@code DELETE /<index>}; a missing index (status 404) is not an error. */
    public void deleteIndex(String index)
    {
        try
        {
            request("DELETE", '/' + index, null);
        }
        catch (HttpError e)
        {
            if (e.status != 404)
                throw e;
        }
    }

    /** Extracts the sorted set of {@code _id}s from a {@code _search} response. */
    public static Set<String> hitIds(JsonNode searchResponse)
    {
        Set<String> ids = new TreeSet<>();
        for (JsonNode hit : searchResponse.path("hits").path("hits"))
            ids.add(hit.path("_id").asText());
        return ids;
    }

    /** Thrown by {@link #request} on a non-2xx response; exposes the HTTP status code. */
    public static final class HttpError extends AssertionError
    {
        public final int status;

        HttpError(int status, String message)
        {
            super(message);
            this.status = status;
        }
    }

    /** Raw REST call; fails with {@link HttpError} on any non-2xx status. Body may be null (e.g. DELETE). */
    public JsonNode request(String method, String path, String body)
    {
        try
        {
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(baseUrl + path))
                                                     .timeout(Duration.ofSeconds(30))
                                                     .header("Content-Type", "application/json");
            HttpRequest.BodyPublisher publisher = body == null
                                                  ? HttpRequest.BodyPublishers.noBody()
                                                  : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8);
            HttpResponse<String> response = http.send(builder.method(method, publisher).build(),
                                                      HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300)
                throw new HttpError(response.statusCode(),
                                    String.format("OpenSearch %s %s failed with status %d: %s",
                                                  method, path, response.statusCode(), response.body()));
            return response.body().isEmpty() ? MAPPER.createObjectNode() : MAPPER.readTree(response.body());
        }
        catch (IOException e)
        {
            throw new UncheckedIOException("OpenSearch " + method + ' ' + path + " failed", e);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }
}
