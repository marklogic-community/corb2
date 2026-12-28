/*
  * * Copyright (c) 2004-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
  * *
  * * Licensed under the Apache License, Version 2.0 (the "License");
  * * you may not use this file except in compliance with the License.
  * * You may obtain a copy of the License at
  * *
  * * http://www.apache.org/licenses/LICENSE-2.0
  * *
  * * Unless required by applicable law or agreed to in writing, software
  * * distributed under the License is distributed on an "AS IS" BASIS,
  * * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  * * See the License for the specific language governing permissions and
  * * limitations under the License.
  * *
  * * The use of the Apache License does not indicate that this project is
  * * affiliated with the Apache Software Foundation.
 */
package com.marklogic.developer.corb;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.Timer;
import java.util.TimerTask;

import com.marklogic.xcc.ContentSource;
import com.marklogic.xcc.ModuleInvoke;
import com.marklogic.xcc.Request;
import com.marklogic.xcc.ResultSequence;
import com.marklogic.xcc.Session;
import com.marklogic.xcc.exceptions.RequestException;
import com.marklogic.xcc.exceptions.RetryableQueryException;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;

import static com.marklogic.developer.corb.TransformOptions.FAILED_URI_TOKEN;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 *
 * @author Mads Hansen, MarkLogic Corporation
 */
class PausableThreadPoolExecutorTest {

    @Test
    void testPauseIsPausedResumeIsRunning() {
        BlockingQueue<Runnable> queue = mock(BlockingQueue.class);
        RejectedExecutionHandler handler = mock(RejectedExecutionHandler.class);
        PausableThreadPoolExecutor instance = new PausableThreadPoolExecutor(1, 1, 1000, TimeUnit.MILLISECONDS, queue, handler);

        assertFalse(instance.isPaused());
        assertTrue(instance.isRunning());

        instance.pause();

        assertTrue(instance.isPaused());
        assertFalse(instance.isRunning());

        instance.resume();

        assertFalse(instance.isPaused());
        assertTrue(instance.isRunning());
    }

    @Test
    void testBeforeExecute() {
        BlockingQueue<Runnable> queue = mock(BlockingQueue.class);
        RejectedExecutionHandler handler = mock(RejectedExecutionHandler.class);
        PausableThreadPoolExecutor executor = new PausableThreadPoolExecutor(1, 1, 1000, TimeUnit.MILLISECONDS, queue, handler);
        Thread thread = mock(Thread.class);
        Runnable runnable = mock(Runnable.class);
        executor.pause();

        LocalDateTime startedAt = LocalDateTime.now();
        int howLongToWait = 200;
        TimerTask deferResume = new TimerTask() {
                    @Override
                    public void run() {
                        executor.resume();
                    }
                };
        new Timer().schedule(deferResume, howLongToWait);
        executor.beforeExecute(thread, runnable);
        Duration elapsedTime = Duration.between(startedAt, LocalDateTime.now());
        assertTrue(elapsedTime.toMillis() >= howLongToWait);
    }

    @Test
    void testAfterExecutePassing() {
        BlockingQueue<Runnable> queue = mock(BlockingQueue.class);
        RejectedExecutionHandler handler = mock(RejectedExecutionHandler.class);
        PausableThreadPoolExecutor executor = new PausableThreadPoolExecutor(1, 1, 1000, TimeUnit.MILLISECONDS, queue, handler);
        Runnable runnable = mock(Runnable.class);
        Throwable throwable = mock(Throwable.class);
        Thread thread = mock(Thread.class);
        Thread.currentThread().setName("passing");
        executor.beforeExecute(thread, runnable);
        executor.afterExecute(runnable, throwable);
        assertEquals(1, executor.getNumSucceededUris());
        assertEquals(0, executor.getNumFailedUris());
    }

    @Test
    void testAfterExecuteFailing() {
        BlockingQueue<Runnable> queue = mock(BlockingQueue.class);
        RejectedExecutionHandler handler = mock(RejectedExecutionHandler.class);
        PausableThreadPoolExecutor executor = new PausableThreadPoolExecutor(1, 1, 1000, TimeUnit.MILLISECONDS, queue, handler);
        Runnable runnable = mock(Runnable.class);
        Throwable throwable = mock(Throwable.class);
        Thread thread = mock(Thread.class);
        Thread.currentThread().setName(FAILED_URI_TOKEN + "foo");
        executor.beforeExecute(thread, runnable);
        executor.afterExecute(runnable, throwable);
        assertEquals(0, executor.getNumSucceededUris());
        assertEquals(1, executor.getNumFailedUris());
    }

    @Test
    void testAfterExecuteThrowsException() {
        BlockingQueue<Runnable> queue = mock(BlockingQueue.class);
        RejectedExecutionHandler handler = mock(RejectedExecutionHandler.class);
        PausableThreadPoolExecutor executor = new PausableThreadPoolExecutor(1, 1, 1000, TimeUnit.MILLISECONDS, queue, handler);
        Runnable runnable = mock(Runnable.class);
        Throwable throwable = mock(Throwable.class);
        executor.afterExecute(runnable, throwable);
        assertEquals(0, executor.getNumSucceededUris());
        assertEquals(0, executor.getNumFailedUris());
    }

    @Test
    void testTopURIs() {
        BlockingQueue<Runnable> queue = mock(BlockingQueue.class);
        RejectedExecutionHandler handler = mock(RejectedExecutionHandler.class);
        PausableThreadPoolExecutor executor = new PausableThreadPoolExecutor(1, 1, 1000, TimeUnit.MILLISECONDS, queue, handler);
        executor.topUriList.setSize(2);
        executor.topUriList.add("URI1", 6L);
        executor.topUriList.add("URI1", 6L);
        executor.topUriList.add("URI2", 5L);
        executor.topUriList.add("URI3", 4L);
        executor.topUriList.add("URI4", 3L);
        executor.topUriList.add("URI5", 2L);
        executor.topUriList.add("URI6", 7L);
        executor.topUriList.add("URI7", 1L);
        executor.topUriList.add("URI8", null);
        assertEquals(2, executor.topUriList.getData().size());
        assertNotNull(executor.topUriList.getData().get("URI1"));
        assertNotNull(executor.topUriList.getData().get("URI6"));
    }

    @Test
    void testTopUriListSizeZero(){
        BlockingQueue<Runnable> queue = mock(BlockingQueue.class);
        RejectedExecutionHandler handler = mock(RejectedExecutionHandler.class);
        PausableThreadPoolExecutor executor = new PausableThreadPoolExecutor(1, 1, 1000, TimeUnit.MILLISECONDS, queue, handler);
        executor.topUriList.setSize(0);
        executor.topUriList.add("URI1", 6L);
        executor.topUriList.add("URI1", 6L);
        executor.topUriList.add("URI2", 5L);
        assertTrue(executor.topUriList.getData().isEmpty());
    }

    @Test
    void testTopUriListSizeOne(){
        BlockingQueue<Runnable> queue = mock(BlockingQueue.class);
        RejectedExecutionHandler handler = mock(RejectedExecutionHandler.class);
        PausableThreadPoolExecutor executor = new PausableThreadPoolExecutor(1, 1, 1000, TimeUnit.MILLISECONDS, queue, handler);
        executor.topUriList.setSize(1);
        executor.topUriList.add("URI1", 6L);
        executor.topUriList.add("URI1", 6L);
        executor.topUriList.add("URI2", 5L);
        assertEquals(1, executor.topUriList.getData().size());
        assertNotNull(executor.topUriList.getData().get("URI1"));
    }

    private static String[] makeUris(String prefix, int count) {
        String[] uris = new String[count];
        for (int i = 0; i < count; i++) {
            uris[i] = prefix + i + ".xml";
        }
        return uris;
    }

    private static Transform newMockedTransform(String[] uris, boolean failOnError, Session session) throws Exception {
        ContentSource cs = mock(ContentSource.class);
        when(cs.newSession()).thenReturn(session);
        ContentSourcePool csp = mock(ContentSourcePool.class);
        when(csp.get()).thenReturn(cs);
        ModuleInvoke request = mock(ModuleInvoke.class);
        when(session.newModuleInvoke(any())).thenReturn(request);

        Transform task = new Transform();
        task.setContentSourcePool(csp);
        task.setModuleURI("process.xqy");
        task.setInputURI(uris);
        task.setFailOnError(failOnError);
        Properties props = new Properties();
        props.setProperty(Options.QUERY_RETRY_LIMIT, "2");
        props.setProperty(Options.QUERY_RETRY_INTERVAL, "0");
        task.setProperties(props);
        return task;
    }

    private static PausableThreadPoolExecutor newExecutor(int threads) {
        return new PausableThreadPoolExecutor(
            threads,
            threads,
            10,
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(),
            new ThreadPoolExecutor.CallerRunsPolicy()
        );
    }

    @Test
    void testBatchAndPartialBatchUriCounts() throws Exception {
        PausableThreadPoolExecutor executor = newExecutor(1);
        CompletionService<String[]> cs = new ExecutorCompletionService<>(executor);
        Session session = mock(Session.class);
        ResultSequence seq = mock(ResultSequence.class);
        when(session.submitRequest(any(Request.class))).thenReturn(seq);

        cs.submit(newMockedTransform(makeUris("/full-", 25), false, session));
        cs.submit(newMockedTransform(makeUris("/partial-", 3), false, session));
        cs.take().get();
        cs.take().get();
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(28L, executor.getNumSucceededUris());
        assertEquals(0L, executor.getNumFailedUris());
    }

    @Test
    void testSingleUriBatchCountUnchanged() throws Exception {
        PausableThreadPoolExecutor executor = newExecutor(1);
        CompletionService<String[]> cs = new ExecutorCompletionService<>(executor);
        Session session = mock(Session.class);
        ResultSequence seq = mock(ResultSequence.class);
        when(session.submitRequest(any(Request.class))).thenReturn(seq);

        cs.submit(newMockedTransform(new String[]{"/single.xml"}, false, session));
        cs.take().get();
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(1L, executor.getNumSucceededUris());
        assertEquals(0L, executor.getNumFailedUris());
    }

    @Test
    void testDelimiterContainingUrisCountedExactly() throws Exception {
        PausableThreadPoolExecutor executor = newExecutor(1);
        CompletionService<String[]> cs = new ExecutorCompletionService<>(executor);
        Session session = mock(Session.class);
        ResultSequence seq = mock(ResultSequence.class);
        when(session.submitRequest(any(Request.class))).thenReturn(seq);

        cs.submit(newMockedTransform(new String[]{"/doc;part=1.xml", "/doc;part=2.xml"}, false, session));
        cs.take().get();
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(2L, executor.getNumSucceededUris());
        assertEquals(0L, executor.getNumFailedUris());
    }

    @Test
    void testFailedBatchCountsAllUrisInBatch() throws Exception {
        PausableThreadPoolExecutor executor = newExecutor(1);
        CompletionService<String[]> cs = new ExecutorCompletionService<>(executor);
        Session session = mock(Session.class);
        RequestException nonRetriable = new RequestException("boom", mock(Request.class));
        when(session.submitRequest(any(Request.class))).thenThrow(nonRetriable);

        cs.submit(newMockedTransform(makeUris("/fail-", 25), false, session));
        cs.take().get();
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(0L, executor.getNumSucceededUris());
        assertEquals(25L, executor.getNumFailedUris());
    }

    @Test
    void testFailFastBatchCountsAllUrisInBatch() throws Exception {
        PausableThreadPoolExecutor executor = newExecutor(1);
        CompletionService<String[]> cs = new ExecutorCompletionService<>(executor);
        Session session = mock(Session.class);
        RequestException nonRetriable = new RequestException("boom", mock(Request.class));
        when(session.submitRequest(any(Request.class))).thenThrow(nonRetriable);

        cs.submit(newMockedTransform(makeUris("/failfast-", 25), true, session));
        assertThrows(java.util.concurrent.ExecutionException.class, () -> cs.take().get());
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(0L, executor.getNumSucceededUris());
        assertEquals(25L, executor.getNumFailedUris());
    }

    @Test
    void testRetriedBatchNotDoubleCounted() throws Exception {
        PausableThreadPoolExecutor executor = newExecutor(1);
        CompletionService<String[]> cs = new ExecutorCompletionService<>(executor);
        Session session = mock(Session.class);
        ResultSequence seq = mock(ResultSequence.class);
        RetryableQueryException transientError = mock(RetryableQueryException.class);
        when(session.submitRequest(any(Request.class)))
            .thenThrow(transientError)
            .thenReturn(seq);

        cs.submit(newMockedTransform(makeUris("/retry-", 5), false, session));
        cs.take().get();
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));

        verify(session, times(2)).submitRequest(any(Request.class));
        assertEquals(5L, executor.getNumSucceededUris());
        assertEquals(0L, executor.getNumFailedUris());
    }

    @Test
    void testConcurrentMixedBatchesCountedExactly() throws Exception {
        PausableThreadPoolExecutor executor = newExecutor(4);
        CompletionService<String[]> cs = new ExecutorCompletionService<>(executor);

        int total = 0;
        List<Integer> batchSizes = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            batchSizes.add(25);
        }
        batchSizes.add(3);
        for (int i = 0; i < batchSizes.size(); i++) {
            int size = batchSizes.get(i);
            total += size;
            Session session = mock(Session.class);
            ResultSequence seq = mock(ResultSequence.class);
            when(session.submitRequest(any(Request.class))).thenReturn(seq);
            cs.submit(newMockedTransform(makeUris("/c-" + i + "-", size), false, session));
        }
        for (int i = 0; i < batchSizes.size(); i++) {
            cs.take().get();
        }
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(total, executor.getNumSucceededUris());
        assertEquals(0L, executor.getNumFailedUris());
    }

    @Test
    void testNoModuleTaskCountsZeroUris() throws Exception {
        PausableThreadPoolExecutor executor = newExecutor(1);
        CompletionService<String[]> cs = new ExecutorCompletionService<>(executor);
        Transform task = new Transform();
        task.setInputURI(makeUris("/noop-", 10));

        cs.submit(task);
        cs.take().get();
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(0L, executor.getNumSucceededUris());
        assertEquals(0L, executor.getNumFailedUris());
    }

}
