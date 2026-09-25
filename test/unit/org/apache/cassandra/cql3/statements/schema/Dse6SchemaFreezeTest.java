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

package org.apache.cassandra.cql3.statements.schema;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.service.DseUpgradeGuards;

import static org.apache.cassandra.config.CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The schema freeze of the DSE 6 upgrade (decision 3 of the plan review): every kind of schema statement is
 * refused in {@code DSE_6} mode, through the client path and the internal one alike, unless
 * {@code cassandra.internode_compatibility_mode.allow_ddl} is set.
 */
public class Dse6SchemaFreezeTest extends CQLTester
{
    private InternodeCompatibilityMode modeBefore;

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        DseCompatRefusals.reset();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        DseCompatRefusals.reset();
    }

    @Test
    public void everySchemaStatementIsRefusedInDse6Mode() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");

        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        String[] statements = {
            "CREATE KEYSPACE dse6_frozen WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
            "ALTER KEYSPACE " + KEYSPACE + " WITH durable_writes = false",
            "DROP KEYSPACE " + KEYSPACE,
            "CREATE TABLE " + KEYSPACE + ".dse6_frozen (k int PRIMARY KEY)",
            "ALTER TABLE %s ADD w int",
            "DROP TABLE %s",
            "CREATE INDEX dse6_frozen_idx ON %s (v)",
            "CREATE CUSTOM INDEX dse6_frozen_sai ON %s (v) USING 'StorageAttachedIndex'",
            "CREATE TYPE " + KEYSPACE + ".dse6_frozen_type (a int)",
            "CREATE MATERIALIZED VIEW " + KEYSPACE + ".dse6_frozen_view AS SELECT k, v FROM %s WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)",
            "CREATE FUNCTION " + KEYSPACE + ".dse6_frozen_fn (a int) RETURNS NULL ON NULL INPUT RETURNS int LANGUAGE java AS 'return a;'",
            "CREATE TRIGGER dse6_frozen_trigger ON %s USING 'org.apache.cassandra.triggers.AuditTrigger'",
        };
        for (String statement : statements)
        {
            assertThatThrownBy(() -> execute(statement))
            .as(statement)
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageStartingWith(DseUpgradeGuards.SCHEMA_FROZEN)
            .hasMessageContaining("-Dcassandra.internode_compatibility_mode.allow_ddl=true");
        }
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(statements.length);

        // DML and reads are not affected by the freeze
        execute("INSERT INTO %s (k, v) VALUES (2, 2)");
        assertRows(execute("SELECT k, v FROM %s WHERE k = 2"), row(2, 2));
        assertThat(currentTable()).isEqualTo(table);
    }

    @Test
    public void thePropertyLiftsTheFreeze() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        try (WithProperties properties = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            execute("ALTER TABLE %s ADD w int");
            execute("INSERT INTO %s (k, v, w) VALUES (1, 1, 1)");
            assertRows(execute("SELECT w FROM %s WHERE k = 1"), row(1));
        }
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isZero();
        assertThatThrownBy(() -> execute("ALTER TABLE %s ADD x int")).isInstanceOf(InvalidRequestException.class);
    }

    @Test
    public void noneModeIsUnchanged() throws Throwable
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("ALTER TABLE %s ADD w int");
        execute("DROP TABLE %s");
        assertThat(DseCompatRefusals.total()).isZero();
    }
}
