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

import java.util.List;
import java.util.Objects;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

/**
 * The token ranges of a target that did not keep some writes of an epoch.
 */
public final class Gap extends JournalValue
{
    private final Target target;
    private final List<Range<Token>> ranges;

    public Gap(Target target, List<Range<Token>> ranges)
    {
        this.target = Objects.requireNonNull(target);
        this.ranges = Ids.list(ranges);
    }

    public Target target()
    {
        return target;
    }

    public List<Range<Token>> ranges()
    {
        return ranges;
    }

    @Override
    Object[] fields()
    {
        return new Object[]{ "target", target, "ranges", ranges };
    }
}
