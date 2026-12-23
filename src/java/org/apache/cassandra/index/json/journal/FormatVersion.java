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

package org.apache.cassandra.index.json.journal;

/**
 * The format of the index files, {@code major.minor}. A reader reads every minor of its major: a minor adds record
 * types and fields, which older readers skip.
 */
public final class FormatVersion extends JournalValue
{
    /** The only format of this release. */
    public static final FormatVersion V1_0 = new FormatVersion(1, 0);

    private final int major;
    private final int minor;

    /**
     * @param major from 0 to 65,535
     * @param minor from 0 to 65,535
     */
    public FormatVersion(int major, int minor)
    {
        if (major < 0 || major > 0xFFFF || minor < 0 || minor > 0xFFFF)
            throw new IllegalArgumentException("Not a format version: " + major + '.' + minor);
        this.major = major;
        this.minor = minor;
    }

    public int major()
    {
        return major;
    }

    public int minor()
    {
        return minor;
    }

    /**
     * @return whether this release reads the format
     */
    public boolean isReadable()
    {
        return major == V1_0.major;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "major", major, "minor", minor };
    }
}
