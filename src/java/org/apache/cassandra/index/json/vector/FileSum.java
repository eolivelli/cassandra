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

/**
 * The length of a file and the CRC32C of all its bytes, as the manifest records them.
 */
final class FileSum
{
    final long length;
    final int checksum;

    FileSum(long length, int checksum)
    {
        this.length = length;
        this.checksum = checksum;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof FileSum && length == ((FileSum) other).length && checksum == ((FileSum) other).checksum;
    }

    @Override
    public int hashCode()
    {
        return 31 * Long.hashCode(length) + checksum;
    }

    @Override
    public String toString()
    {
        return length + " bytes, checksum " + Integer.toHexString(checksum);
    }
}
