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

package org.apache.kafka.coordinator.transaction;

import org.apache.kafka.common.Node;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TxnMarkerQueueTest {
    @Test
    public void testAddIterateAndRemoveMarkers() {
        Node initialDestination = new Node(1, "host", 9092);
        TxnMarkerQueue queue = new TxnMarkerQueue(initialDestination);
        PendingCompleteTxnAndMarkerEntry first = marker("first");
        PendingCompleteTxnAndMarkerEntry second = marker("second");
        PendingCompleteTxnAndMarkerEntry third = marker("third");

        queue.addMarkers(2, first);
        queue.addMarkers(2, second);
        queue.addMarkers(5, third);

        assertEquals(initialDestination, queue.destination());
        assertEquals(3, queue.totalNumMarkers());
        assertEquals(2, queue.totalNumMarkers(2));
        assertEquals(1, queue.totalNumMarkers(5));
        assertEquals(0, queue.totalNumMarkers(9));

        Map<Integer, Integer> markerCounts = new HashMap<>();
        queue.forEachTxnTopicPartition((partition, markers) -> markerCounts.put(partition, markers.size()));
        assertEquals(Map.of(2, 2, 5, 1), markerCounts);

        BlockingQueue<PendingCompleteTxnAndMarkerEntry> removed = queue.removeMarkersForTxnTopicPartition(2).orElseThrow();
        assertEquals(List.of(first, second), List.copyOf(removed));
        assertEquals(1, queue.totalNumMarkers());
        assertFalse(queue.removeMarkersForTxnTopicPartition(2).isPresent());

        Node updatedDestination = new Node(3, "other-host", 9093);
        queue.setDestination(updatedDestination);
        assertEquals(updatedDestination, queue.destination());
        assertTrue(queue.removeMarkersForTxnTopicPartition(5).isPresent());
        assertEquals(0, queue.totalNumMarkers());
    }

    private static PendingCompleteTxnAndMarkerEntry marker(String transactionalId) {
        return new PendingCompleteTxnAndMarkerEntry(
            new PendingCompleteTxn(transactionalId, 0, null, null),
            null);
    }
}
