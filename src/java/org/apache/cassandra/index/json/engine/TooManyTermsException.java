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

package org.apache.cassandra.index.json.engine;

/**
 * Thrown by a read of a shard whose patterns have more terms to read than {@link EngineSettings#maxPatternTerms}.
 */
public final class TooManyTermsException extends RuntimeException
{
    TooManyTermsException(long maxTerms)
    {
        super("The patterns have more than " + maxTerms + " terms to read in a shard", null, false, false);
    }
}
