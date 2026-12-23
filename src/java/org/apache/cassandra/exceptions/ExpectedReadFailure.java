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

package org.apache.cassandra.exceptions;

/**
 * Marks the exceptions with which a replica refuses a read in the normal course of its work, such as a search beyond
 * its limits. They are logged at a limited rate, and the coordinator gets their {@linkplain #getReason() reason}
 * whether the read was local or remote.
 */
public interface ExpectedReadFailure extends InternalRequestExecutionException
{
}
