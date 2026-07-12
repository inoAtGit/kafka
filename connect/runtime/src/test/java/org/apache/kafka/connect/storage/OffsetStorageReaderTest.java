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
package org.apache.kafka.connect.storage;

import org.apache.kafka.connect.errors.ConnectException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.mockito.stubbing.Answer;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class OffsetStorageReaderTest {

    @Mock
    private Converter taskKeyConverter;

    @Mock
    private Converter taskValueConverter;

    @Mock
    private OffsetBackingStore offsetBackingStore;

    @Test
    public void testSerializationErrorPropagates() {
        OffsetStorageReaderImpl offsetStorageReader = new OffsetStorageReaderImpl(
                offsetBackingStore, "namespace", taskKeyConverter, taskValueConverter);
        Map<String, String> partition = Map.of("file", "input.txt");
        RuntimeException cause = new RuntimeException("serialization failed");
        when(taskKeyConverter.fromConnectData("namespace", null, List.of("namespace", partition)))
                .thenThrow(cause);

        ConnectException exception = assertThrows(ConnectException.class,
                () -> offsetStorageReader.offset(partition));

        assertSame(cause, exception.getCause());
        verifyNoInteractions(offsetBackingStore);
    }

    @Test
    public void testDeserializationErrorPropagates() {
        OffsetStorageReaderImpl offsetStorageReader = new OffsetStorageReaderImpl(
                offsetBackingStore, "namespace", taskKeyConverter, taskValueConverter);
        Map<String, String> partition = Map.of("file", "input.txt");
        byte[] serializedKey = {1};
        byte[] serializedValue = {2};
        RuntimeException cause = new RuntimeException("deserialization failed");
        ByteBuffer keyBuffer = ByteBuffer.wrap(serializedKey);
        when(taskKeyConverter.fromConnectData("namespace", null, List.of("namespace", partition)))
                .thenReturn(serializedKey);
        when(offsetBackingStore.get(Set.of(keyBuffer)))
                .thenReturn(CompletableFuture.completedFuture(Map.of(keyBuffer, ByteBuffer.wrap(serializedValue))));
        when(taskValueConverter.toConnectData("namespace", serializedValue)).thenThrow(cause);

        ConnectException exception = assertThrows(ConnectException.class,
                () -> offsetStorageReader.offset(partition));

        assertSame(cause, exception.getCause());
    }

    @Test
    @Timeout(60)
    public void testClosingOffsetReaderWhenOffsetStoreHangs() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        OffsetStorageReaderImpl offsetStorageReaderImpl = new OffsetStorageReaderImpl(
                offsetBackingStore, "namespace", taskKeyConverter, taskValueConverter);

        CountDownLatch latch = new CountDownLatch(1);

        // Hanging `offsetBackingStore.get()`
        doAnswer(invocation -> {
            latch.countDown();
            CompletableFuture<Void> future = new CompletableFuture<>();
            future.get(9999, TimeUnit.SECONDS);
            throw new RuntimeException("Should never get here");
        }).when(offsetBackingStore).get(any());

        // Connector task thread hanging
        executor.submit(() -> {
            // Does call offsetBackingStore.get() and hangs
            offsetStorageReaderImpl.offsets(Collections.emptyList());
        });

        // Ensure the task is hanging
        latch.await();

        verify(offsetBackingStore, times(1)).get(any());

        // The herder thread should not block when trying to close `offsetStorageReaderImpl`
        // and complete before test timeout
        offsetStorageReaderImpl.close();

        executor.shutdownNow();
        if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
            throw new RuntimeException("Failed to shutdown executor");
        }
    }

    @Test
    @Timeout(60)
    public void testClosingOffsetReaderWhenOffsetStoreHangsAndHasIncompleteFutures() throws Exception {
        // Test similar to `testClosingOffsetReaderWhenOffsetStoreHangs` above, but in this case
        // `OffsetStorageReaderImpl.offsetReadFutures` contains a future when `offsetStorageReaderImpl.close()` is called.

        ExecutorService executor = Executors.newFixedThreadPool(2);
        CompletableFuture<?> hangingFuture = mock(CompletableFuture.class);

        OffsetStorageReaderImpl offsetStorageReaderImpl = new OffsetStorageReaderImpl(
                offsetBackingStore, "namespace", taskKeyConverter, taskValueConverter);

        CountDownLatch latchTask1 = new CountDownLatch(1);
        CountDownLatch latchTask2 = new CountDownLatch(1);

        // Mock hanging future
        doAnswer(invocation -> {
            CompletableFuture<Void> future = new CompletableFuture<>();
            future.get(9999, TimeUnit.SECONDS);
            throw new RuntimeException("Should never get here");
        }).when(hangingFuture).get();

        // Mock `offsetBackingStore.get()`
        doAnswer(new Answer<Object>() {
                int callCount = 0;

                @Override
                public Object answer(InvocationOnMock invocation) throws Throwable {
                    if (callCount == 0) {
                        callCount += 1;
                        // First connector task
                        latchTask1.countDown();
                        return hangingFuture;
                    } else {
                        // Second connector task
                        latchTask2.countDown();
                        CompletableFuture<Void> future = new CompletableFuture<>();
                        future.get(9999, TimeUnit.SECONDS);
                        throw new RuntimeException("Should never get here");
                    }
                }
            }
        ).when(offsetBackingStore).get(any());


        // Connector task thread calls `offsets()` --> hangs on `hangingFuture.get()`
        // --> the future is added to `offsetStorageReaderImpl.offsetReadFutures` and never removed
        executor.submit(() -> {
            offsetStorageReaderImpl.offsets(Collections.emptyList());
        });
        // Ensure first task is hanging
        latchTask1.await();

        verify(offsetBackingStore, times(1)).get(any());
        verify(hangingFuture, times(1)).get();

        // Another connector task thread calls `offsets()` --> hangs on offsetBackingStore.get()
        // --> the future is never added to `offsetStorageReaderImpl.offsetReadFutures`
        executor.submit(() -> {
            offsetStorageReaderImpl.offsets(Collections.emptyList());
        });
        // Ensure second task is hanging
        latchTask2.await();

        verify(offsetBackingStore, times(2)).get(any());

        // The herder thread should not block when trying to close `offsetStorageReaderImpl` and should complete
        // before the test timeout
        offsetStorageReaderImpl.close();

        // The hanging future should be cancelled by `close()`
        verify(hangingFuture, times(1)).cancel(true);

        executor.shutdownNow();
        if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
            throw new RuntimeException("Failed to shutdown executor");
        }
    }
}
