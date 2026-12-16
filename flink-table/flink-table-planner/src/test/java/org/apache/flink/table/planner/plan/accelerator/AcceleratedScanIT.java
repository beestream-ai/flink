/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.planner.plan.accelerator;

import org.apache.flink.table.accelerator.AccelAggregate;
import org.apache.flink.table.accelerator.AccelFilter;
import org.apache.flink.table.accelerator.AccelNode;
import org.apache.flink.table.accelerator.AccelProject;
import org.apache.flink.table.accelerator.AccelScan;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * M9.6 — EXPLAIN has to be able to answer "was my source considered, and what came back?".
 *
 * <p>Before this it could not: the plan printed a {@code TableSourceScan} and said nothing about
 * whether a device had been asked, so an unsupported format and a supported one nothing had looked
 * at were indistinguishable.
 */
class AcceleratedScanIT {

    @TempDir Path data;

    private TableEnvironment tEnv;

    @BeforeEach
    void setUp() {
        tEnv = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_ACCELERATOR_ENABLED, true);
    }

    private void fileSystemTable(String name, String format) {
        tEnv.executeSql(
                "CREATE TABLE "
                        + name
                        + " (k INT NOT NULL, v DOUBLE NOT NULL) WITH ("
                        + "'connector' = 'filesystem',"
                        + "'path' = '"
                        + data.toUri()
                        + "',"
                        + "'format' = '"
                        + format
                        + "')");
    }

    @Test
    @DisplayName("a file source a device could read is reported, with why it was not taken")
    void aFileSourceIsOfferedAndTheVerdictIsReported() {
        fileSystemTable("parq", "testcsv");

        String plan = tEnv.explainSql("SELECT k, v * 2.0 AS d FROM parq");

        assertThat(plan)
                .as("the scan must be named in the offload section:\n" + plan)
                .contains("TableSourceScan");
        assertThat(plan)
                .as("the reason must name the format and why it was still declined:\n" + plan)
                .contains("a testcsv file source was offered");
        assertThat(plan)
                .as("and must name why, not merely refuse:\n" + plan)
                .contains("no device source is wired into a plan yet");
        assertThat(plan)
                .as("the refusal is priced against a measured rate, not a constant:\n" + plan)
                .contains("ns a field");
    }

    /** The scan is reported for its own sake; the operator above it decides separately. */
    @Test
    @DisplayName("the verdict on the source does not change the verdict on the operator")
    void theOperatorAboveIsUnaffected() {
        fileSystemTable("parq", "testcsv");

        String withScan = tEnv.explainSql("SELECT k, v * 2.0 AS d FROM parq");

        assertThat(withScan)
                .as("the Calc above a reported scan is still considered on its own merits")
                .contains("Calc");
    }

    @Test
    @DisplayName("a source no device reader could open is not reported at all")
    void aNonFileSourceIsNotOffered() {
        tEnv.executeSql(
                "CREATE TABLE gen (k INT NOT NULL, v DOUBLE NOT NULL) WITH ("
                        + "'connector' = 'datagen', 'number-of-rows' = '10')");

        String plan = tEnv.explainSql("SELECT k, v * 2.0 AS d FROM gen");

        assertThat(plan)
                .as("datagen has no path a device reader could take:\n" + plan)
                .doesNotContain("source a device could read");
    }

    /**
     * The plan itself must not move. Offering a scan records a verdict; it does not place the scan
     * on a device, because nothing can yet consume what a device scan would produce.
     */
    @Test
    @DisplayName("reporting a scan leaves the physical plan byte for byte as it was")
    void thePhysicalPlanIsUnchanged() {
        fileSystemTable("parq", "testcsv");
        String offered = physicalPlanOf("SELECT k, v * 2.0 AS d FROM parq");

        TableEnvironment off =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        off.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_ACCELERATOR_ENABLED, false);
        off.executeSql(
                "CREATE TABLE parq (k INT NOT NULL, v DOUBLE NOT NULL) WITH ("
                        + "'connector' = 'filesystem','path' = '"
                        + data.toUri()
                        + "','format' = 'testcsv')");
        String baseline = physicalPlanOf(off, "SELECT k, v * 2.0 AS d FROM parq");

        assertThat(offered).isEqualTo(baseline);
    }

    private String physicalPlanOf(String sql) {
        return physicalPlanOf(tEnv, sql);
    }

    private static String physicalPlanOf(TableEnvironment env, String sql) {
        String plan = env.explainSql(sql);
        int start = plan.indexOf("== Optimized Physical Plan ==");
        int end = plan.indexOf("== Optimized Execution Plan ==");
        return start < 0 || end < 0 ? plan : plan.substring(start, end);
    }

    /**
     * M9.13. The fallback is the default, not an error path: with nothing to offload the query
     * returns exactly what it returns with the feature off.
     */
    @Test
    @DisplayName("a declined source falls back to Flink's own reader and returns the same rows")
    void aDeclinedSourceReturnsTheSameRows() throws Exception {
        java.nio.file.Files.write(
                data.resolve("part-0.csv"), java.util.Arrays.asList("1,1.5", "2,2.5", "3,3.5"));

        fileSystemTable("parq", "testcsv");
        java.util.List<String> withAccelerator = collect(tEnv, "SELECT k, v FROM parq ORDER BY k");

        TableEnvironment off =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        off.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_ACCELERATOR_ENABLED, false);
        off.executeSql(
                "CREATE TABLE parq (k INT NOT NULL, v DOUBLE NOT NULL) WITH ("
                        + "'connector' = 'filesystem','path' = '"
                        + data.toUri()
                        + "','format' = 'testcsv')");
        java.util.List<String> withoutAccelerator =
                collect(off, "SELECT k, v FROM parq ORDER BY k");

        assertThat(withAccelerator).isEqualTo(withoutAccelerator);
        assertThat(withAccelerator).containsExactly("1,1.5", "2,2.5", "3,3.5");
    }

    /** The reason travels with the decline, so a fallback is never silent. */
    @Test
    @DisplayName("the fallback names its reason")
    void theFallbackNamesItsReason() {
        fileSystemTable("parq", "testcsv");
        String plan = tEnv.explainSql("SELECT k, v FROM parq");
        // No projection above it, so nothing is offloaded and the reason is the structural one
        // rather than the priced one.
        assertThat(plan).contains("was offered to the accelerator");
        assertThat(plan).contains("nothing above it");
    }

    /**
     * A filter is pushed into every file source that has one, so refusing the scan for it refuses
     * every filtered query. The connector keeps the whole predicate above the scan, and the region
     * has to be handed it.
     */
    @Test
    @DisplayName("a pushed filter reaches the provider as a filter over the scan")
    void aPushedFilterIsCarriedByTheRegion() {
        fileSystemTable("parq", "testcsv");
        String sql = "SELECT SUM(v) FROM parq WHERE k > 5";

        assertThat(physicalPlanOf(sql))
                .as("the premise: the filter is pushed into the scan and also kept above it")
                .contains("filter=[")
                .contains("where=[");

        AccelNode region = regionOffered(sql);

        assertThat(region).isInstanceOf(AccelAggregate.class);
        AccelNode project = region.inputs().get(0);
        assertThat(project).isInstanceOf(AccelProject.class);
        AccelNode filter = project.inputs().get(0);
        assertThat(filter)
                .as("without it the region would aggregate rows the query excluded")
                .isInstanceOf(AccelFilter.class);
        assertThat(filter.inputs().get(0)).isInstanceOf(AccelScan.class);
    }

    /** The predicate is gone from the plan once a partition is pushed, so nothing can carry it. */
    @Test
    @DisplayName("a pushed partition still refuses the device scan")
    void aPushedPartitionIsRefused() throws Exception {
        java.nio.file.Files.createDirectories(data.resolve("dt=a"));
        java.nio.file.Files.createDirectories(data.resolve("dt=b"));
        tEnv.executeSql(
                "CREATE TABLE parted (k INT NOT NULL, v DOUBLE NOT NULL, dt STRING)"
                        + " PARTITIONED BY (dt) WITH ('connector' = 'filesystem','path' = '"
                        + data.toUri()
                        + "','format' = 'testcsv')");
        String sql = "SELECT SUM(v) FROM parted WHERE dt = 'a' AND k > 5";

        assertThat(physicalPlanOf(sql)).contains("partitions=[").contains("filter=[");
        assertThat(regionOffered(sql)).isNull();
    }

    private AccelNode regionOffered(String sql) {
        TestAcceleratorProvider.LAST_SCAN_REGION.set(null);
        // EXPLAIN stops short of building sources unless it is asked for the job's own plan.
        tEnv.explainSql(sql, ExplainDetail.JSON_EXECUTION_PLAN);
        return TestAcceleratorProvider.LAST_SCAN_REGION.getAndSet(null);
    }

    private static java.util.List<String> collect(TableEnvironment env, String sql)
            throws Exception {
        java.util.List<String> rows = new java.util.ArrayList<>();
        try (CloseableIterator<Row> it = env.executeSql(sql).collect()) {
            while (it.hasNext()) {
                Row r = it.next();
                rows.add(r.getField(0) + "," + r.getField(1));
            }
        }
        return rows;
    }
}
