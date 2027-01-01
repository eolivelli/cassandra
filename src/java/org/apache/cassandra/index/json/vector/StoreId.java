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
package org.apache.cassandra.index.json.vector;

import org.apache.cassandra.index.json.lifecycle.IndexOptions;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * What tells a store from every other one, in the header of each of its files: the creation nonce of its index and the
 * incarnation, which grows each time the store starts again from empty.
 */
final class StoreId
{
    final String nonce;
    final long incarnation;

    StoreId(String nonce, long incarnation)
    {
        checkArgument(IndexOptions.isNonce(nonce), "Not a nonce: %s", nonce);
        checkArgument(incarnation > 0, "Not an incarnation: %s", incarnation);
        this.nonce = nonce;
        this.incarnation = incarnation;
    }

    long nonceHigh()
    {
        return Long.parseUnsignedLong(nonce.substring(0, 16), 16);
    }

    long nonceLow()
    {
        return Long.parseUnsignedLong(nonce.substring(16), 16);
    }

    @Override
    public String toString()
    {
        return nonce + '/' + incarnation;
    }
}
