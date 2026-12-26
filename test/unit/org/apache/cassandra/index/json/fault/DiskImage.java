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

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;

/** The files of a directory at the instant of a crash. */
public interface DiskImage
{
    /**
     * Gives the directory the content it had at the crash, modification times included. What the crashed process still
     * does before it is stopped is thus undone; it must be stopped first.
     */
    void restore() throws IOException;

    /**
     * @return the content of each file
     */
    Map<Path, byte[]> files();
}
