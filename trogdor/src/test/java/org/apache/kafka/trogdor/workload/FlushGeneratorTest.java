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

package org.apache.kafka.trogdor.workload;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.errors.InterruptException;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

public class FlushGeneratorTest {
    @Test
    @SuppressWarnings("unchecked")
    public void testConstantFlushGenerator() {
        KafkaProducer<String, String> producer = mock(KafkaProducer.class);
        ConstantFlushGenerator generator = new ConstantFlushGenerator(2);

        assertEquals(2, generator.messagesPerFlush());
        generator.increment(producer);
        verify(producer, never()).flush();
        generator.increment(producer);
        verify(producer).flush();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testConstantFlushGeneratorIgnoresInterruptException() {
        KafkaProducer<String, String> producer = mock(KafkaProducer.class);
        doThrow(new InterruptException("test interruption")).when(producer).flush();
        ConstantFlushGenerator generator = new ConstantFlushGenerator(1);

        assertDoesNotThrow(() -> generator.increment(producer));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGaussianFlushGenerator() {
        KafkaProducer<String, String> producer = mock(KafkaProducer.class);
        GaussianFlushGenerator generator = new GaussianFlushGenerator(1, 0);

        assertEquals(1, generator.messagesPerFlushAverage());
        assertEquals(0, generator.messagesPerFlushDeviation());
        generator.increment(producer);
        verify(producer).flush();
    }
}
