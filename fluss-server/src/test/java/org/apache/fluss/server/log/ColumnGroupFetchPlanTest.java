/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.log;

import org.apache.fluss.exception.InvalidColumnProjectionException;
import org.apache.fluss.metadata.ColumnGroupSchemaGetter;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests how a fetch over a table with column groups (FIP-45) is mapped onto the base log. */
class ColumnGroupFetchPlanTest {

    // table row: geo(0, group), id(1), payload(2), label(3), meta(4, group)
    // base row:  id(0), payload(1), label(2)
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("geo", DataTypes.STRING())
                    .columnGroup("geo_group")
                    .column("id", DataTypes.INT())
                    .column("payload", DataTypes.VARIANT())
                    .column("label", DataTypes.STRING())
                    .column("meta", DataTypes.VARIANT())
                    .columnGroup("meta_group")
                    .build();

    private static final Schema PLAIN_SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("payload", DataTypes.VARIANT())
                    .build();

    @Test
    void testVariantFieldHintsMoveToBaseRowPositions() {
        ColumnGroupFetchPlan plan = plan(SCHEMA, new int[] {4, 2, 1});
        assertThat(plan.baseProjection(new int[] {4, 2, 1})).containsExactly(1, 0);
        assertThat(plan.touchedGroups()).containsExactly("meta_group");

        Map<Integer, List<String>> hints = new LinkedHashMap<>();
        hints.put(2, Arrays.asList("action", "count"));
        hints.put(4, Collections.singletonList("rank"));
        // the base VARIANT column is second in the base row; the hint for the column of the
        // column group is left out
        assertThat(plan.baseVariantFields(hints))
                .containsOnlyKeys(1)
                .containsEntry(1, Arrays.asList("action", "count"));

        assertThat(plan.baseVariantFields(Collections.singletonMap(4, hints.get(4)))).isEmpty();
        assertThat(plan.baseVariantFields(Collections.emptyMap())).isEmpty();
    }

    @Test
    void testVariantFieldHintForUnknownColumnIsRejected() {
        ColumnGroupFetchPlan plan = plan(SCHEMA, new int[] {2});
        for (int column : new int[] {-1, 5}) {
            assertThatThrownBy(
                            () ->
                                    plan.baseVariantFields(
                                            Collections.singletonMap(
                                                    column, Collections.singletonList("a"))))
                    .isInstanceOf(InvalidColumnProjectionException.class)
                    .hasMessageContaining("Variant field hints");
        }
    }

    @Test
    void testTableWithoutColumnGroupsKeepsItsHints() {
        SchemaGetter schemaGetter = new TestingSchemaGetter(1, PLAIN_SCHEMA);
        ColumnGroupFetchPlan plan =
                ColumnGroupFetchPlan.plan(PLAIN_SCHEMA, new int[] {1}, schemaGetter);
        assertThat(plan.hasColumnGroups()).isFalse();
        Map<Integer, List<String>> hints =
                Collections.singletonMap(1, Collections.singletonList("action"));
        // untouched, whatever they are: the projection of the log validates them as before
        assertThat(plan.baseVariantFields(hints)).isSameAs(hints);
        Map<Integer, List<String>> unknown =
                Collections.singletonMap(9, Collections.singletonList("action"));
        assertThat(plan.baseVariantFields(unknown)).isSameAs(unknown);
    }

    private static ColumnGroupFetchPlan plan(Schema schema, int[] projection) {
        return ColumnGroupFetchPlan.plan(
                schema,
                projection,
                ColumnGroupSchemaGetter.base(new TestingSchemaGetter(1, schema)));
    }
}
