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

package org.apache.cassandra.index.json.fault;

/** What a crash leaves on the disk. */
public enum CrashKind
{
    /** The process dies: everything it had written stays, synced or not. A later machine crash can still lose it. */
    PROCESS,
    /**
     * The machine dies, and everything that was not synced is lost: writes, and the creations, renames and deletions of
     * files whose directory was not synced. A file whose name is durable but whose content never was is empty.
     */
    MACHINE
}
