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

package org.apache.cassandra.perfparity.engine;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.SplittableRandom;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.cassandra.perfparity.workload.Workload;

/**
 * Dependency-light OpenSearch REST client over {@link java.net.http.HttpClient}, the same approach as the
 * migration parity tests' {@code OpenSearchFixture}.
 *
 * <p>Documents are written WITHOUT {@code ?refresh=true}: near-real-time visibility (default
 * {@code refresh_interval}) is OpenSearch's normal write path; per-document refresh would be pathological
 * for a throughput benchmark. {@link #finishLoad()} issues one explicit {@code _refresh} so searches see
 * the whole loaded corpus. This is a semantic difference from Cassandra, where writes are immediately
 * queryable — see the report caveats.
 */
public final class OpenSearchClient implements EngineClient
{
    private final HttpClient http;
    private final String baseUrl;
    private final Workload workload;

    public OpenSearchClient(String baseUrl, Workload workload)
    {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.workload = workload;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    @Override
    public String engineName()
    {
        return "opensearch";
    }

    @Override
    public void setupSchema()
    {
        int status = request("PUT", '/' + workload.index(), workload.openSearchIndexJson());
        if (status >= 300 && status != 400) // 400 resource_already_exists_exception → idempotent create
            throw new IllegalStateException("create index failed with status " + status);
    }

    @Override
    public void truncate()
    {
        int status = request("DELETE", '/' + workload.index(), null);
        if (status >= 300 && status != 404)
            throw new IllegalStateException("delete index failed with status " + status);
        expect2xx("PUT", '/' + workload.index(), workload.openSearchIndexJson());
    }

    @Override
    public void write(long id)
    {
        expect2xx("PUT", '/' + workload.index() + "/_doc/" + id, workload.openSearchDoc(id));
    }

    @Override
    public boolean readById(long id)
    {
        // ?_source=false: existence-check parity with the Cassandra client's `SELECT id ... WHERE id = ?` —
        // neither point-read path returns the document payload (see the README request-parity caveat).
        int status = request("GET", '/' + workload.index() + "/_doc/" + id + "?_source=false", null);
        if (status == 200)
            return true;
        if (status == 404) // a miss, not an error (Cassandra returns an empty result for a missing id too)
            return false;
        throw new IllegalStateException("GET _doc/" + id + " failed with status " + status);
    }

    @Override
    public void search(int queryIndex, SplittableRandom rnd)
    {
        expect2xx("POST", '/' + workload.index() + "/_search", workload.openSearchSearch(queryIndex, rnd));
    }

    @Override
    public void finishLoad()
    {
        expect2xx("POST", '/' + workload.index() + "/_refresh", null);
    }

    /**
     * Cheap corpus sanity check before a mixed run: {@code GET /index/_count} must report at least
     * {@code expectedRows} searchable documents ({@code load} ends with an explicit {@code _refresh}, so a
     * completed load is fully visible). More documents than {@code expectedRows} are fine — earlier mixed
     * runs append ids beyond the loaded corpus.
     */
    @Override
    public void verifyCorpus(long expectedRows)
    {
        HttpResponse<String> response = send("GET", '/' + workload.index() + "/_count", null);
        if (response.statusCode() != 200)
            throw new IllegalStateException("GET " + workload.index() + "/_count failed with status " +
                                            response.statusCode() + " — was the corpus loaded? (perf-parity load --engine opensearch ...)");
        long count;
        try
        {
            count = new ObjectMapper().readTree(response.body()).get("count").asLong();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException("unparseable _count response: " + response.body(), e);
        }
        if (count < expectedRows)
            throw new IllegalStateException("index " + workload.index() + " holds " + count + " documents but --rows is " +
                                            expectedRows + " — load the corpus first (perf-parity load --engine opensearch --rows " +
                                            expectedRows + " ...) or pass the loaded row count");
    }

    @Override
    public void close()
    {
        // java.net.http.HttpClient has no close() on JDK 11-20 API level; connections are reclaimed with the client
    }

    private void expect2xx(String method, String path, String body)
    {
        int status = request(method, path, body);
        if (status < 200 || status >= 300)
            throw new IllegalStateException("OpenSearch " + method + ' ' + path + " failed with status " + status);
    }

    /** Raw REST call; returns the HTTP status. The body is consumed (and discarded) so latency includes it. */
    private int request(String method, String path, String body)
    {
        return send(method, path, body).statusCode();
    }

    private HttpResponse<String> send(String method, String path, String body)
    {
        try
        {
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(baseUrl + path))
                                                     .timeout(Duration.ofSeconds(60))
                                                     .header("Content-Type", "application/json");
            HttpRequest.BodyPublisher publisher = body == null
                                                  ? HttpRequest.BodyPublishers.noBody()
                                                  : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8);
            return http.send(builder.method(method, publisher).build(),
                             HttpResponse.BodyHandlers.ofString());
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
