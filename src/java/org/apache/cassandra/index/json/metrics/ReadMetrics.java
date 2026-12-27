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

package org.apache.cassandra.index.json.metrics;

import com.codahale.metrics.Meter;

/**
 * What the read path of one JSON index measures and nothing else counts. An update takes no lock.
 */
public final class ReadMetrics
{
    /** The rows that a filter could not be tested on, which no answer has. */
    public final Meter matchFailures = new Meter();
    /** The answers of this coordinator that can miss rows, which the client is told. */
    public final Meter incompleteAnswers = new Meter();
}
