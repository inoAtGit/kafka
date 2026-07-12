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

import org.apache.kafka.common.metrics.Metrics;

import static org.apache.kafka.clients.consumer.internals.ConsumerUtils.CONSUMER_SHARE_METRIC_GROUP;

public class KafkaShareConsumerMetrics extends AbstractConsumerMetricsManager {
    private final PollMetrics pollMetrics;

    public KafkaShareConsumerMetrics(Metrics metrics) {
        this(new MetricsLedger(metrics));
    }

    private KafkaShareConsumerMetrics(MetricsLedger metrics) {
        super(metrics);
        pollMetrics = new PollMetrics(metrics, CONSUMER_SHARE_METRIC_GROUP);
    }

    public void recordPollStart(long pollStartMs) {
        pollMetrics.recordPollStart(pollStartMs);
    }

    public void recordPollEnd(long pollEndMs) {
        pollMetrics.recordPollEnd(pollEndMs);
    }
}
