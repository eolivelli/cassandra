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

package org.apache.cassandra.index.json.lifecycle;

import org.junit.Test;

import org.apache.cassandra.utils.CassandraVersion;

import static org.assertj.core.api.Assertions.assertThat;

public class StatementRulesTest
{
    @Test
    public void testReleasesWithTheIndex()
    {
        assertThat(StatementRules.FIRST_RELEASE).isEqualTo(new CassandraVersion("5.0.7.0"));
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("5.0.7.0"))).isTrue();
        // a pre-release of the first release, as the builds of the branch report
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("5.0.7.0-SNAPSHOT"))).isTrue();
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("5.0.7.1"))).isTrue();
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("5.0.8.0"))).isTrue();
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("5.1.0.0"))).isTrue();
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("6.0.0.0"))).isTrue();

        // releases of Apache Cassandra
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("5.0.7"))).isFalse();
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("5.0.8"))).isFalse();
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("6.0.0"))).isFalse();
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("5.0.6.9"))).isFalse();
        assertThat(StatementRules.hasJsonIndex(new CassandraVersion("4.1.10"))).isFalse();
    }
}
