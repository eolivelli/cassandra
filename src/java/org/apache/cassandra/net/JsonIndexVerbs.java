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

package org.apache.cassandra.net;

import java.io.IOException;
import java.util.Objects;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.exceptions.IncompatibleSchemaException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.io.IVersionedAsymmetricSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The payloads and the handlers of the verbs of the JSON index, which the index installs when its first instance on the
 * node is made. A node without a JSON index reads none of them: the message fails as one about an unknown table does,
 * the connection stays up.
 * <p>
 * A node that does not have the verbs cannot read the header of such a message, and closes the connection at each one:
 * the sender must check the replica first, with {@link #isKnownBy}.
 * <p>
 * What is installed serves the whole node: it is installed once, and stays when the last index is dropped. The
 * serializers and the handlers of the requests run on the network thread that received the message, a large one
 * included. So a serializer only copies bytes, and allocates nothing for a count that it has not checked. A handler
 * only hands the message over, and answers itself when it refuses one: what it throws is logged as an error of the
 * thread.
 */
public final class JsonIndexVerbs
{
    /**
     * The first release that reads the verbs. The builds of this release without them have the same number.
     */
    public static final CassandraVersion FIRST_RELEASE = new CassandraVersion("5.0.7.0");

    static final Payload searchRequest = new Payload();
    static final Payload searchResponse = new Payload();
    static final Payload cancelRequest = new Payload();
    static final Payload staleKeysRequest = new Payload();
    static final Payload heldHintsRequest = new Payload();
    static final Payload heldHintsResponse = new Payload();

    private JsonIndexVerbs()
    {
    }

    /**
     * Installs what the index does with a search and its answer.
     *
     * @throws IllegalStateException if this was done before, as for the other verbs
     */
    public static <Q, R> void installSearch(IVersionedAsymmetricSerializer<Q, Q> request,
                                            IVersionedAsymmetricSerializer<R, R> response,
                                            IVerbHandler<Q> handler)
    {
        searchResponse.install(response, null);
        searchRequest.install(request, Objects.requireNonNull(handler));
    }

    /**
     * Installs what the index does with the cancellation of a search.
     */
    public static <T> void installCancel(IVersionedAsymmetricSerializer<T, T> request, IVerbHandler<T> handler)
    {
        cancelRequest.install(request, Objects.requireNonNull(handler));
    }

    /**
     * Installs what the index does with the keys whose entries another node found stale.
     */
    public static <T> void installStaleKeys(IVersionedAsymmetricSerializer<T, T> request, IVerbHandler<T> handler)
    {
        staleKeysRequest.install(request, Objects.requireNonNull(handler));
    }

    /**
     * Installs what the index does with the question whether this node holds hints for the sender, and its answer.
     */
    public static <Q, R> void installHeldHints(IVersionedAsymmetricSerializer<Q, Q> request,
                                               IVersionedAsymmetricSerializer<R, R> response,
                                               IVerbHandler<Q> handler)
    {
        heldHintsResponse.install(response, null);
        heldHintsRequest.install(request, Objects.requireNonNull(handler));
    }

    /**
     * Reads the release from its text at each call: to be asked once for each replica of a statement.
     *
     * @return whether the release that a node gossips has the verbs. It does not prove that the node has them: a build
     * of {@link #FIRST_RELEASE} without them gives the same answer
     */
    public static boolean isKnownBy(InetAddressAndPort endpoint)
    {
        return endpoint.equals(FBUtilities.getBroadcastAddressAndPort())
               || areInRelease(Gossiper.instance.getReleaseVersion(endpoint));
    }

    /**
     * @return whether a release has the verbs; a pre-release of the first one has them. Releases of three numbers are
     * those of Apache Cassandra, which has none
     */
    public static boolean areInRelease(@Nullable CassandraVersion release)
    {
        if (release == null || release.hotfix < 0)
            return false;
        int patchOrder = release.compareTo(FIRST_RELEASE, true);
        return patchOrder > 0 || patchOrder == 0 && release.hotfix >= FIRST_RELEASE.hotfix;
    }

    /** The serializer and the handler of a verb, which call those installed. */
    static final class Payload implements IVersionedAsymmetricSerializer<Object, Object>, IVerbHandler<Object>
    {
        private static final class Installed
        {
            final IVersionedAsymmetricSerializer<Object, Object> serializer;
            @Nullable
            final IVerbHandler<Object> handler;

            Installed(IVersionedAsymmetricSerializer<Object, Object> serializer, @Nullable IVerbHandler<Object> handler)
            {
                this.serializer = serializer;
                this.handler = handler;
            }
        }

        @Nullable
        private volatile Installed installed;

        @SuppressWarnings("unchecked") // a verb is only sent with the payload that its serializer writes
        private synchronized void install(IVersionedAsymmetricSerializer<?, ?> serializer,
                                          @Nullable IVerbHandler<?> handler)
        {
            Objects.requireNonNull(serializer);
            if (installed != null)
                throw new IllegalStateException("A handler of the verb of the JSON index is installed already");
            installed = new Installed((IVersionedAsymmetricSerializer<Object, Object>) serializer,
                                      (IVerbHandler<Object>) handler);
        }

        @VisibleForTesting
        void uninstall()
        {
            installed = null;
        }

        private Installed installed()
        {
            Installed current = installed;
            if (current == null)
                throw new IllegalStateException("No JSON index was opened on this node");
            return current;
        }

        @Override
        public void serialize(Object payload, DataOutputPlus out, int version) throws IOException
        {
            installed().serializer.serialize(payload, out, version);
        }

        @Override
        public Object deserialize(DataInputPlus in, int version) throws IOException
        {
            Installed current = installed;
            if (current == null)
                throw new IncompatibleSchemaException(RequestFailureReason.INCOMPATIBLE_SCHEMA,
                                                      "A message of the JSON index reached a node that opened none");
            return current.serializer.deserialize(in, version);
        }

        @Override
        public long serializedSize(Object payload, int version)
        {
            return installed().serializer.serializedSize(payload, version);
        }

        @Override
        public void doVerb(Message<Object> message) throws IOException
        {
            installed().handler.doVerb(message);
        }
    }
}
