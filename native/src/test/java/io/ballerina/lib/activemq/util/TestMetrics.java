/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com)
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.activemq.util;

import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.metrics.DefaultMetricRegistry;
import io.ballerina.runtime.observability.metrics.Metric;
import io.ballerina.runtime.observability.metrics.Tag;

import java.util.Arrays;
import java.util.stream.Stream;

/**
 * Test utility that reads the metrics the connector has recorded.
 */
public final class TestMetrics {

    private TestMetrics() {
    }

    /**
     * Whether this run records metrics: a run without observability has none to check.
     *
     * @return true if the connector has counted an event
     */
    public static boolean areMetricsRecorded() {
        return metrics("event_total").findAny().isPresent();
    }

    /**
     * Whether a metric has a series with the given tag.
     *
     * @param name  the metric name
     * @param key   the tag key
     * @param value the tag value
     * @return true if it has
     */
    public static boolean hasMetric(BString name, BString key, BString value) {
        Tag tag = new Tag(key.getValue(), value.getValue());
        return metrics(name.getValue()).anyMatch(metric -> metric.getId().getTags().contains(tag));
    }

    private static Stream<Metric> metrics(String name) {
        return Arrays.stream(DefaultMetricRegistry.getInstance().getAllMetrics())
                .filter(metric -> metric.getId().getName().equals(name));
    }
}
