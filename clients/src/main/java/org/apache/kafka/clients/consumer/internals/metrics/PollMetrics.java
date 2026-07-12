/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.clients.consumer.internals.metrics;

import org.apache.kafka.common.metrics.Measurable;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.stats.Avg;
import org.apache.kafka.common.metrics.stats.Max;

import java.util.concurrent.TimeUnit;

final class PollMetrics {
    private final Sensor timeBetweenPollSensor;
    private final Sensor pollIdleSensor;
    private long lastPollMs;
    private long pollStartMs;
    private long timeSinceLastPollMs;

    PollMetrics(MetricsLedger metrics, String metricGroupName) {
        Measurable lastPoll = (mConfig, now) -> {
            if (lastPollMs == 0L)
                return -1d;
            else
                return TimeUnit.SECONDS.convert(now - lastPollMs, TimeUnit.MILLISECONDS);
        };
        metrics.addMetric(
            metrics.metricName(
                "last-poll-seconds-ago",
                metricGroupName,
                "The number of seconds since the last poll() invocation."
            ),
            lastPoll
        );

        timeBetweenPollSensor = metrics.sensor("time-between-poll");
        timeBetweenPollSensor.add(
            metrics.metricName(
                "time-between-poll-avg",
                metricGroupName,
                "The average delay between invocations of poll() in milliseconds."
            ),
            new Avg()
        );
        timeBetweenPollSensor.add(
            metrics.metricName(
                "time-between-poll-max",
                metricGroupName,
                "The max delay between invocations of poll() in milliseconds."
            ),
            new Max()
        );

        pollIdleSensor = metrics.sensor("poll-idle-ratio-avg");
        pollIdleSensor.add(
            metrics.metricName(
                "poll-idle-ratio-avg",
                metricGroupName,
                "The average fraction of time the consumer's poll() is idle as opposed to waiting for the user code to process records."
            ),
            new Avg()
        );
    }

    void recordPollStart(long pollStartMs) {
        this.pollStartMs = pollStartMs;
        timeSinceLastPollMs = lastPollMs != 0L ? pollStartMs - lastPollMs : 0;
        timeBetweenPollSensor.record(timeSinceLastPollMs);
        lastPollMs = pollStartMs;
    }

    void recordPollEnd(long pollEndMs) {
        long pollTimeMs = pollEndMs - pollStartMs;
        long pollCycleTimeMs = pollTimeMs + timeSinceLastPollMs;
        double pollIdleRatio = pollCycleTimeMs == 0 ? 0.0 : (pollTimeMs * 1.0 / pollCycleTimeMs);
        pollIdleSensor.record(pollIdleRatio);
    }
}
