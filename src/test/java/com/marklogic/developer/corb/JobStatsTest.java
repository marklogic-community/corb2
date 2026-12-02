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

import java.io.IOException;
import java.io.StringReader;
import java.util.*;
import java.util.concurrent.CompletionService;

import javax.xml.namespace.NamespaceContext;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.transform.TransformerConfigurationException;
import javax.xml.transform.TransformerFactory;
import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathExpressionException;
import javax.xml.xpath.XPathFactory;

import com.marklogic.developer.corb.util.XmlUtils;
import com.marklogic.xcc.*;
import com.marklogic.xcc.exceptions.RequestException;
import com.marklogic.xcc.impl.SessionImpl;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import static org.mockito.Mockito.*;

class JobStatsTest {
    private static final String FOO = "foo";
    private static final String BAR = "bar";
    private static final String METRICS_DB = "metricsDB";

    private Manager managerWithOptions(TransformOptions options) {
        Manager manager = mock(Manager.class);
        when(manager.getOptions()).thenReturn(options != null ? options : new TransformOptions());
        return manager;
    }

    private Document newDocument() throws ParserConfigurationException {
        return XmlUtils.newSecureDocumentBuilderFactoryInstance().newDocumentBuilder().newDocument();
    }

    private Element newParentElement(Document doc) {
        Element parent = doc.createElement("parent");
        doc.appendChild(parent);
        return parent;
    }

    @Test
    void testGetAverageTransactionTimeNoCompletedTasks() {
        Manager manager = mock(Manager.class);
        JobStats jobStats = new JobStats(manager);
        double average = jobStats.getAverageTransactionTime(5000L, 0L, 0L);
        assertFalse(Double.isInfinite(average));
        assertEquals(0, (int) average);
    }

    @Test
    void testGetAverageTransactionNoValues() {
        Manager manager = mock(Manager.class);
        JobStats jobStats = new JobStats(manager);
        double average = jobStats.getAverageTransactionTime(0L, 0L, 0L);
        assertFalse(Double.isInfinite(average));
        assertEquals(0, average, 0.00);
    }

    @Test
    void testGetAverageTransactionTimeNoFailed() {
        Manager manager = mock(Manager.class);
        JobStats jobStats = new JobStats(manager);
        assertFalse(Double.isInfinite(jobStats.getAverageTransactionTime(50L, 0L, 3000L)));
    }

    @Test
    void testGetAverageTransactionTimeNoSuccessful() {
        Manager manager = mock(Manager.class);
        JobStats jobStats = new JobStats(manager);
        double answer = jobStats.getAverageTransactionTime(50L, 300L, 0L);
        assertFalse(Double.isInfinite(answer));

        Double averageOfOne = jobStats.getAverageTransactionTime(3L, 2L, 1L);
        assertEquals(1d, averageOfOne, 0.00);

        Double averageMoreSuccess = jobStats.getAverageTransactionTime(3L, 0L, 3L);
        Double averageMoreFailed = jobStats.getAverageTransactionTime(3L, 3L, 0L);
        assertEquals(averageMoreSuccess, averageMoreFailed);
        assertEquals(1d, averageMoreFailed, 0.00);
        assertEquals(averageOfOne, averageMoreSuccess);
    }

    @Test
    void getHostName() {
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setJobName("JobStatsTest");
        Manager manager = new Manager();
        manager.options = transformOptions;
        JobStats jobStats = new JobStats(manager);
        assertNotNull(jobStats.getHost());
    }

    @Test
    void epochMillisAsFormattedDateString() {
        assertEquals(20, JobStats.epochMillisAsFormattedDateString(0).length());
    }

    @Test
    void testToString() {
        Manager manager = new Manager();
        JobStats jobStats = new JobStats(manager);
        assertTrue(jobStats.toString().startsWith("{"));
        assertTrue(jobStats.toString().endsWith("}"));
    }

    @Test
	void testNullName() {
	    Manager manager = new Manager();
		JobStats jobStats = new JobStats(manager);

		assertXMLJSONNotNull(jobStats);
	}

	@Test
	void testFailedUris() {
        Manager manager = new Manager();
        TransformOptions options = new TransformOptions();
        options.setJobName("myJob");
        manager.options = options;
		JobStats jobStats = new JobStats(manager);

		assertXMLJSONNotNull(jobStats);
	}

	private void assertXMLJSONNotNull(JobStats jobStats) {
		String xml = jobStats.toXmlString();
        assertNotNull(xml);
        assertNotNull(jobStats.toJSON());
        assertNotNull(jobStats.toJSON(true));
	}

	@Test
	void testXMLRanks() throws ParserConfigurationException, SAXException, IOException, XPathExpressionException {
		Map<String, Long> nodeVal = new HashMap<>();
        nodeVal.put("URI6", 1L);
        nodeVal.put("URI3", 4L);
        nodeVal.put("URI1", 6L);
		nodeVal.put("URI2", 5L);
		nodeVal.put("URI4", 3L);
		nodeVal.put("URI5", 2L);

		Manager manager = new Manager();
		PausableThreadPoolExecutor threadPoolExecutor = mock(PausableThreadPoolExecutor.class);
		when(threadPoolExecutor.getTopUris()).thenReturn(nodeVal);
		Monitor monitor = new Monitor(threadPoolExecutor, mock(CompletionService.class), manager);
		monitor.setTaskCount(1);
        manager.monitor = monitor;
        JobStats jobStats = new JobStats(manager);

		assertXMLJSONNotNull(jobStats);
		DocumentBuilderFactory dbFactory = XmlUtils.newSecureDocumentBuilderFactoryInstance();
		dbFactory.setNamespaceAware(true);
		DocumentBuilder dBuilder;
		dBuilder = dbFactory.newDocumentBuilder();
		Document doc = dBuilder.parse(new InputSource(new StringReader(jobStats.toXmlString())));
        XPathFactory factory = XmlUtils.newSecureXPathFactoryInstance();
        NamespaceContext nsContext = new NamespaceContext() {
            public String getNamespaceURI(String prefix) {
                return "c".equals(prefix) ? JobStats.CORB_NAMESPACE : null;
            }
            public Iterator getPrefixes(String val) {
                return null;
            }
            public String getPrefix(String uri) {
                return null;
            }
        };
        XPath xpath = factory.newXPath();
        xpath.setNamespaceContext(nsContext);

        String uri = (String) xpath.evaluate("/c:job/c:slowTransactions/c:Uri[1]/c:uri/text()", doc, XPathConstants.STRING);
        String rank = (String) xpath.evaluate("/c:job/c:slowTransactions/c:Uri[1]/c:rank/text()", doc, XPathConstants.STRING);
        assertEquals("1", rank);
        assertEquals(uri, "URI" + rank);

        uri = (String) xpath.evaluate("/c:job/c:slowTransactions/c:Uri[last()]/c:uri/text()", doc, XPathConstants.STRING);
        rank = (String) xpath.evaluate("/c:job/c:slowTransactions/c:Uri[last()]/c:rank/text()", doc, XPathConstants.STRING);
        assertEquals("6", rank);
        assertEquals(uri, "URI" + rank);
	}

	@Test
    void testToXMLWithEmptyJobStats() {
        DocumentBuilderFactory documentBuilderFactory = XmlUtils.newSecureDocumentBuilderFactoryInstance();
        List<JobStats> jobStatsList = new ArrayList<>();
        Document doc = JobStats.toXML(documentBuilderFactory, jobStatsList, true);
        assertNotNull(doc);
        assertEquals(0,doc.getDocumentElement().getChildNodes().getLength());
    }

    @Test
    void testToXMLRedactUris() {
        DocumentBuilderFactory documentBuilderFactory = XmlUtils.newSecureDocumentBuilderFactoryInstance();
        List<JobStats> jobStatsList = new ArrayList<>();
        Manager manager = mock(Manager.class);
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setShouldRedactUris(true);
        when(manager.getOptions()).thenReturn(transformOptions);
        JobStats jobStat = new JobStats(manager);
        PausableThreadPoolExecutor threadPool = mock(PausableThreadPoolExecutor.class);
        List<String> failed = new ArrayList<>();
        failed.add("uri1");
        when(threadPool.getFailedUris()).thenReturn(failed);

        Map<String, Long> top = new HashMap<>();
        top.put("uri", 10000L);
        when(threadPool.getTopUris()).thenReturn(top);
        jobStat.refreshThreadPoolExecutorStats(threadPool);
        jobStatsList.add(jobStat);
        Document doc = JobStats.toXML(documentBuilderFactory, jobStatsList, false);
        assertNotNull(doc);
        Element documentElement = doc.getDocumentElement();
        assertNotNull(documentElement);
        assertEquals(0, documentElement.getElementsByTagNameNS(JobStats.CORB_NAMESPACE, "failedTransactions").getLength());
        assertEquals(0, documentElement.getElementsByTagNameNS(JobStats.CORB_NAMESPACE, "slowTransactions").getLength());
    }

    @Test
    void testToXMLDoNotRedactUris() {
        DocumentBuilderFactory documentBuilderFactory = XmlUtils.newSecureDocumentBuilderFactoryInstance();
        List<JobStats> jobStatsList = new ArrayList<>();
        Manager manager = mock(Manager.class);
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setShouldRedactUris(false);
        when(manager.getOptions()).thenReturn(transformOptions);
        JobStats jobStat = new JobStats(manager);
        PausableThreadPoolExecutor threadPool = mock(PausableThreadPoolExecutor.class);
        List<String> failed = new ArrayList<>();
        failed.add("uri1");
        when(threadPool.getFailedUris()).thenReturn(failed);

        Map<String, Long> top = new HashMap<>();
        top.put("uri", 10000L);
        when(threadPool.getTopUris()).thenReturn(top);

        jobStat.refreshThreadPoolExecutorStats(threadPool);
        jobStatsList.add(jobStat);
        Document doc = JobStats.toXML(documentBuilderFactory, jobStatsList, false);
        assertNotNull(doc);
        Element documentElement = doc.getDocumentElement();
        assertNotNull(documentElement);
        assertEquals(1, documentElement.getElementsByTagNameNS(JobStats.CORB_NAMESPACE, "failedTransactions").getLength());
        assertEquals(1, documentElement.getElementsByTagNameNS(JobStats.CORB_NAMESPACE, "slowTransactions").getLength());
    }

    @Test
    void testToXMLParserConfigurationException() {
        DocumentBuilderFactory documentBuilderFactory = mock(DocumentBuilderFactory.class);
        try {
            when(documentBuilderFactory.newDocumentBuilder()).thenThrow(ParserConfigurationException.class);
            List<JobStats> jobStatsList = new ArrayList<>();
            Document doc = JobStats.toXML(documentBuilderFactory, jobStatsList, true);
            assertNull(doc);
        } catch (ParserConfigurationException ex) {
            fail();
        }
    }

    @Test
    void testToXML() {
        DocumentBuilderFactory documentBuilderFactory = XmlUtils.newSecureDocumentBuilderFactoryInstance();
        List<JobStats> jobStatsList = new ArrayList<>();

        Manager manager = mock(Manager.class);
        jobStatsList.add(new JobStats(manager));
        jobStatsList.add(null);
        jobStatsList.add(new JobStats(manager));

        Document doc = JobStats.toXML(documentBuilderFactory, jobStatsList, true);
        assertNotNull(doc);
        assertEquals(2, doc.getDocumentElement().getChildNodes().getLength());
    }

	@Test
    void testLogToServerNullContentSource() {
        ContentSource contentSource = mock(ContentSource.class);
        Manager manager = mock(Manager.class);
        ContentSourcePool csp = mock(ContentSourcePool.class);
        try {
            when(csp.get()).thenReturn(null);
            when(manager.getContentSourcePool()).thenReturn(csp);
            when(manager.getOptions()).thenReturn(mock(TransformOptions.class));
            JobStats jobStats = new JobStats(manager);
            jobStats.logToServer(FOO, BAR);
            verify(contentSource, never()).newSession();
        } catch (CorbException ex) {
            fail();
        }
    }

    @Test
    void testLogToServerException() {
        ContentSource contentSource = mock(ContentSource.class);
        Manager manager = mock(Manager.class);
        ContentSourcePool csp = mock(ContentSourcePool.class);
        try {
            when(csp.get()).thenReturn(null);
            when(manager.getContentSourcePool()).thenReturn(csp);
            when(manager.getOptions()).thenReturn(mock(TransformOptions.class));

            JobStats jobStats = new JobStats(manager);
            jobStats.logToServer(FOO, BAR);
            verify(contentSource, never()).newSession();
        } catch (CorbException ex) {
            fail();
        }
    }

	@Test
    void testLogToServerDefaultLevelNone() {
        ContentSource contentSource = mock(ContentSource.class);
        Manager manager = mock(Manager.class);
        when(manager.getOptions()).thenReturn(mock(TransformOptions.class));
        JobStats jobStats = new JobStats(manager);
        try {
            jobStats.logToServer(contentSource, FOO, BAR);
            verify(contentSource, never()).newSession();
        } catch (RequestException ex) {
            fail();
        }
    }

    @Test
    void testLogToServerWithLogLevel() {
        ContentSource contentSource = mock(ContentSource.class);
        Manager manager = mock(Manager.class);
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setLogMetricsToServerLog("info");
        when(manager.getOptions()).thenReturn(transformOptions);
        when(contentSource.newSession()).thenReturn(mock(Session.class));
        JobStats jobStats = new JobStats(manager);
        try {
            jobStats.logToServer(contentSource, FOO, BAR);
            verify(contentSource, times(1)).newSession();
        } catch (RequestException ex) {
            fail();
        }
    }

    @Test
    void testLogToServerWithNullMessage() {
        ContentSource contentSource = mock(ContentSource.class);
        Manager manager = mock(Manager.class);
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setLogMetricsToServerLog("info");
        when(manager.getOptions()).thenReturn(transformOptions);
        when(contentSource.newSession()).thenReturn(mock(Session.class));
        JobStats jobStats = new JobStats(manager);
        try {
            jobStats.logToServer(contentSource, null, BAR);
            verify(contentSource, times(1)).newSession();
        } catch (RequestException ex) {
            fail();
        }
    }

    @Test
    void testLogToServerWithRequestException() throws RequestException {
        ContentSource contentSource = mock(ContentSource.class);

        Manager manager = mock(Manager.class);
        TransformOptions transformOptions = new TransformOptions();
        Request request = mock(Request.class);
        SessionImpl session = mock(SessionImpl.class);
        transformOptions.setLogMetricsToServerLog("info");
        when(manager.getOptions()).thenReturn(transformOptions);
        when(session.getServerVersion()).thenReturn("MarkLogic TEST.0");
        when(session.newAdhocQuery(anyString())).thenReturn(mock(AdhocQuery.class));
        when(request.getSession()).thenReturn(session);
        when(contentSource.newSession()).thenReturn(session);
        when(session.submitRequest(any())).thenThrow(new RequestException("Boom!", request));
        JobStats jobStats = new JobStats(manager);

        assertThrows(RequestException.class, () -> jobStats.logToServer(contentSource, null, BAR));
    }

    @Test
    void testExecuteModuleWithoutDatabaseConfigured() {
        ContentSource contentSource = mock(ContentSource.class);
        ContentSourcePool csp = mock(ContentSourcePool.class);
        Manager manager = mock(Manager.class);
        TransformOptions transformOptions = new TransformOptions();
        when(manager.getOptions()).thenReturn(transformOptions);
        when(manager.getContentSourcePool()).thenReturn(csp);
        try {
            when(csp.get()).thenReturn(contentSource);
            when(contentSource.newSession()).thenReturn(mock(Session.class));
            JobStats jobStats = new JobStats(manager);
            jobStats.executeModule(FOO);
            verify(contentSource, never()).newSession();
        } catch (CorbException ex) {
            fail();
        }
    }

    @Test
    void testExecuteModule() {
        ContentSource contentSource = mock(ContentSource.class);
        ContentSourcePool csp = mock(ContentSourcePool.class);
        Manager manager = mock(Manager.class);
        when(manager.getContentSourcePool()).thenReturn(csp);
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setMetricsDatabase(METRICS_DB);
        when(manager.getOptions()).thenReturn(transformOptions);
        when(manager.getRequestForModule(any(),any())).thenReturn(mock(Request.class));
        Session session = mock(Session.class);

        try {
            when(session.submitRequest(any())).thenReturn(mock(ResultSequence.class));
            when(csp.get()).thenReturn(contentSource);
            when(contentSource.newSession()).thenReturn(session);
            JobStats jobStats = new JobStats(manager);
            jobStats.executeModule(FOO);
            verify(contentSource, times(1)).newSession();
        } catch (CorbException | RequestException ex) {
            fail();
        }
    }

    @Test
    void testExecuteModuleWithoutCSP() {
        ContentSource contentSource = mock(ContentSource.class);
        Manager manager = mock(Manager.class);
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setMetricsDatabase(METRICS_DB);
        when(manager.getOptions()).thenReturn(transformOptions);
        when(contentSource.newSession()).thenReturn(mock(Session.class));
        JobStats jobStats = new JobStats(manager);
        jobStats.executeModule(FOO);
        verify(contentSource, never()).newSession();
    }

    @Test
    void testExecuteModuleWithNullContentSource() {
        ContentSource contentSource = mock(ContentSource.class);
        ContentSourcePool csp = mock(ContentSourcePool.class);
        Manager manager = mock(Manager.class);
        when(manager.getContentSourcePool()).thenReturn(csp);
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setMetricsDatabase(METRICS_DB);
        when(manager.getOptions()).thenReturn(transformOptions);
        try {
            when(csp.get()).thenReturn(null);
            JobStats jobStats = new JobStats(manager);
            jobStats.executeModule(FOO);
            verify(contentSource, never()).newSession();
        } catch (CorbException ex) {
            fail();
        }
    }

    @Test
    void testExecuteModuleContentSourcePoolGetThrows()  {
        ContentSource contentSource = mock(ContentSource.class);
        ContentSourcePool csp = mock(ContentSourcePool.class);
        Manager manager = mock(Manager.class);
        when(manager.getContentSourcePool()).thenReturn(csp);
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setMetricsDatabase(METRICS_DB);
        when(manager.getOptions()).thenReturn(transformOptions);
        try {
            when(csp.get()).thenThrow(CorbException.class);

            JobStats jobStats = new JobStats(manager);
            jobStats.executeModule(FOO);
            verify(contentSource, never()).newSession();
        } catch (CorbException ex) {
            fail();
        }
    }

    @Test
    void testRefreshMonitorStatsWhenDone() {
        Manager manager = mock(Manager.class);
        Monitor monitor = mock(Monitor.class);
        when(monitor.getTaskCount()).thenReturn(1L);
        when(monitor.getCompletedCount()).thenReturn(1L);
        when(manager.getEndMillis()).thenReturn(5L);
        when(manager.getStartMillis()).thenReturn(1L);
        JobStats jobStats = new JobStats(manager);
        jobStats.refreshMonitorStats(monitor);
        assertNull(jobStats.estimatedTimeOfCompletion);
    }

    @Test
    void testBatchedTaskCountsAndEstimate() {
        TransformOptions options = new TransformOptions();
        options.setBatchSize(25);
        Manager manager = managerWithOptions(options);
        PausableThreadPoolExecutor pool = mock(PausableThreadPoolExecutor.class);
        when(pool.getNumSucceededUris()).thenReturn(111_000L);
        when(pool.getNumFailedUris()).thenReturn(1_000L);
        Monitor monitor = new Monitor(pool, mock(CompletionService.class), manager);
        monitor.setTaskCount(5_600_001L);
        when(manager.getMonitor()).thenReturn(monitor);
        JobStats jobStats = new JobStats(manager);
        jobStats.startMillis = System.currentTimeMillis() - 1_000_000L;

        String json = jobStats.toJSON();
        assertEquals(224_001L, jobStats.taskCount);
        if (jobStats.currentTps != 0) {
            assertEquals(BaseMonitor.getEstimatedTimeCompletion(224_001, 112_000,
                jobStats.currentTps, false), jobStats.estimatedTimeOfCompletion);
        }
        assertTrue(json.contains("\"totalNumberOfTasks\": 224001"));
        assertTrue(json.contains("\"numberOfSucceededTasks\": 111000"));
        assertTrue(json.contains("\"numberOfFailedTasks\": 1000"));
        assertTrue(json.contains("\"estimatedTimeOfCompletion\": \"" + jobStats.estimatedTimeOfCompletion + "\""));

        monitor.setSubmittedTaskCount(112_001);
        jobStats.prevMillis = 0;
        jobStats.tpsForETCList.clear();
        json = jobStats.toJSON();
        assertEquals(112_001L, jobStats.taskCount);
        assertEquals(BaseMonitor.getEstimatedTimeCompletion(112_001, 112_000,
            jobStats.currentTps, false), jobStats.estimatedTimeOfCompletion);
        assertTrue(json.contains("\"totalNumberOfTasks\": 112001"));

        when(pool.getNumSucceededUris()).thenReturn(111_001L);
        when(manager.getStartMillis()).thenReturn(1L);
        when(manager.getEndMillis()).thenReturn(5L);
        json = jobStats.toJSON();
        assertEquals(112_001L, jobStats.taskCount);
        assertNull(jobStats.estimatedTimeOfCompletion);
        assertTrue(json.contains("\"totalNumberOfTasks\": 112001"));
        assertTrue(json.contains("\"numberOfSucceededTasks\": 111001"));
        assertTrue(json.contains("\"numberOfFailedTasks\": 1000"));
    }

    @Test
    void testSingleUriBatchesPreserveTaskCount() {
        Manager manager = managerWithOptions(new TransformOptions());
        Monitor monitor = new Monitor(mock(PausableThreadPoolExecutor.class), mock(CompletionService.class), manager);
        monitor.setTaskCount(26);
        JobStats jobStats = new JobStats(manager);
        jobStats.refreshMonitorStats(monitor);
        assertEquals(26L, jobStats.taskCount);
    }

    @Test
    void testBatchEstimateForSmallAndLargeUriCounts() {
        TransformOptions options = new TransformOptions();
        options.setBatchSize(25);
        Manager manager = managerWithOptions(options);
        Monitor monitor = new Monitor(mock(PausableThreadPoolExecutor.class), mock(CompletionService.class), manager);
        JobStats jobStats = new JobStats(manager);

        monitor.setTaskCount(1);
        jobStats.refreshMonitorStats(monitor);
        assertEquals(1L, jobStats.taskCount);
        monitor.setTaskCount(Long.MAX_VALUE);
        jobStats.refreshMonitorStats(monitor);
        assertEquals(Long.MAX_VALUE / 25 + 1, jobStats.taskCount);
        monitor.setSubmittedTaskCount(0);
        jobStats.refreshMonitorStats(monitor);
        assertEquals(0L, jobStats.taskCount);
    }

    @Test
    void testAddFailedUris() {
        Manager manager = mock(Manager.class);
        PausableThreadPoolExecutor threadPoolExecutor = mock(PausableThreadPoolExecutor.class);
        List<String> uris = new ArrayList<>(1);
        uris.add("uri1");
        when(threadPoolExecutor.getFailedUris()).thenReturn(uris);
        JobStats jobStats = new JobStats(manager);
        jobStats.refreshThreadPoolExecutorStats(threadPoolExecutor);
        try {
            Document document = XmlUtils.newSecureDocumentBuilderFactoryInstance().newDocumentBuilder().newDocument();
            Element element = document.createElement("foo");
            document.appendChild(element);
            jobStats.addFailedUris(element);
            assertTrue(element.hasChildNodes());
        } catch (ParserConfigurationException ex) {
            fail();
        }
    }

    @Test
    void testLogMetrics() throws CorbException {
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setLogMetricsToServerLog("INFO");
        Manager manager = mock(Manager.class);
        ContentSourcePool contentSourcePool = mock(ContentSourcePool.class);
        when(contentSourcePool.get()).thenThrow(new RuntimeException("boom!"));
        when(manager.getOptions()).thenReturn(transformOptions);
        when(manager.getContentSourcePool()).thenReturn(contentSourcePool);

        JobStats jobStats = new JobStats(manager);
        assertThrows(RuntimeException.class, () -> jobStats.logMetrics("test", true, true));
    }

    @Test
    void testLogMetricsWhenMetricsLogLevelNone() throws CorbException {
        TransformOptions transformOptions = new TransformOptions();
        transformOptions.setLogMetricsToServerLog("NONE");
        Manager manager = mock(Manager.class);
        ContentSourcePool contentSourcePool = mock(ContentSourcePool.class);
        when(contentSourcePool.get()).thenThrow(new RuntimeException("boom!"));
        when(manager.getOptions()).thenReturn(transformOptions);
        when(manager.getContentSourcePool()).thenReturn(contentSourcePool);
        JobStats jobStats = new JobStats(manager);
        assertDoesNotThrow( () -> jobStats.logMetrics("test", true, true));
    }

    // -------------------------------------------------------------------------
    // refreshOptions / refreshMonitorStats branch coverage
    // -------------------------------------------------------------------------

    @Test
    void testRefreshOptionsWithNull() {
        Manager manager = mock(Manager.class);
        when(manager.getOptions()).thenReturn(new TransformOptions());
        JobStats jobStats = new JobStats(manager);
        jobStats.refreshOptions(null); // options == null → skip body
    }

    @Test
    void testRefreshMonitorStatsWithZeroTaskCount() {
        Manager manager = mock(Manager.class);
        when(manager.getOptions()).thenReturn(new TransformOptions());
        Monitor monitor = mock(Monitor.class);
        when(monitor.getTaskCount()).thenReturn(0L);
        JobStats jobStats = new JobStats(manager);
        jobStats.refreshMonitorStats(monitor); // taskCount == 0 → skip inner block
        assertEquals(0L, jobStats.taskCount);
    }

    // -------------------------------------------------------------------------
    // setInitTaskRunTime (completely uncovered setter)
    // -------------------------------------------------------------------------

    @Test
    void testSetInitTaskRunTime() {
        Manager manager = mock(Manager.class);
        when(manager.getOptions()).thenReturn(new TransformOptions());
        JobStats jobStats = new JobStats(manager);
        jobStats.setInitTaskRunTime(1234L);
        String xml = jobStats.toXmlString();
        assertNotNull(xml);
        assertTrue(xml.contains("initTaskTime"));
    }

    // -------------------------------------------------------------------------
    // createAndAppendElement Integer overload (completely uncovered)
    // -------------------------------------------------------------------------

    @Test
    void testCreateAndAppendElementWithInteger() throws ParserConfigurationException {
        Document doc = XmlUtils.newSecureDocumentBuilderFactoryInstance().newDocumentBuilder().newDocument();
        Element parent = doc.createElement("parent");
        doc.appendChild(parent);
        Manager manager = mock(Manager.class);
        when(manager.getOptions()).thenReturn(new TransformOptions());
        JobStats jobStats = new JobStats(manager);

        // null → skip
        jobStats.createAndAppendElement(parent, "a", (Integer) null);
        assertEquals(0, parent.getChildNodes().getLength());

        // negative → skip
        jobStats.createAndAppendElement(parent, "b", -1);
        assertEquals(0, parent.getChildNodes().getLength());

        // zero → append
        jobStats.createAndAppendElement(parent, "c", 0);
        assertEquals(1, parent.getChildNodes().getLength());

        // positive → append
        jobStats.createAndAppendElement(parent, "d", 5);
        assertEquals(2, parent.getChildNodes().getLength());
    }

    // -------------------------------------------------------------------------
    // createAndAppendElement Long/Double null branches
    // -------------------------------------------------------------------------

    @Test
    void testCreateAndAppendElementWithNullLong() throws ParserConfigurationException {
        Document doc = newDocument();
        Element parent = newParentElement(doc);
        JobStats jobStats = new JobStats(managerWithOptions(new TransformOptions()));
        jobStats.createAndAppendElement(parent, "a", (Long) null); // null → skip
        assertEquals(0, parent.getChildNodes().getLength());
    }

    @Test
    void testCreateAndAppendElementWithPositiveLongAndDouble() throws ParserConfigurationException {
        Document doc = newDocument();
        Element parent = newParentElement(doc);
        JobStats jobStats = new JobStats(managerWithOptions(new TransformOptions()));

        jobStats.createAndAppendElement(parent, "positiveLong", 5L);
        jobStats.createAndAppendElement(parent, "positiveDouble", 2.5d);

        assertEquals(2, parent.getChildNodes().getLength());
        assertEquals("5", parent.getElementsByTagNameNS(JobStats.CORB_NAMESPACE, "positiveLong").item(0).getTextContent());
        assertEquals("2.5", parent.getElementsByTagNameNS(JobStats.CORB_NAMESPACE, "positiveDouble").item(0).getTextContent());
    }

    @Test
    void testCreateAndAppendElementWithNullAndNegativeDouble() throws ParserConfigurationException {
        Document doc = newDocument();
        Element parent = newParentElement(doc);
        JobStats jobStats = new JobStats(managerWithOptions(new TransformOptions()));
        jobStats.createAndAppendElement(parent, "a", (Double) null); // null → skip
        assertEquals(0, parent.getChildNodes().getLength());
        jobStats.createAndAppendElement(parent, "b", -1.0); // negative → skip
        assertEquals(0, parent.getChildNodes().getLength());
    }

    @Test
    void testCreateJobElementOmitsUserProvidedOptionsInConciseMode() {
        Manager manager = new Manager();
        manager.options = new TransformOptions();
        Map<String, String> userProvidedOptions = new LinkedHashMap<>();
        userProvidedOptions.put("PROCESS-MODULE", "transform.xqy|ADHOC");
        manager.setUserProvidedOptions(userProvidedOptions);

        JobStats jobStats = new JobStats(manager);
        Document doc = jobStats.toXML(true);
        assertNotNull(doc);
        assertEquals(0, doc.getDocumentElement().getElementsByTagNameNS(JobStats.CORB_NAMESPACE, "userProvidedOptions").getLength());
    }

    // -------------------------------------------------------------------------
    // createAndAppendElement Map overload (body mostly uncovered)
    // -------------------------------------------------------------------------

    @Test
    void testCreateAndAppendElementWithMap() throws ParserConfigurationException {
        Document doc = XmlUtils.newSecureDocumentBuilderFactoryInstance().newDocumentBuilder().newDocument();
        Element parent = doc.createElement("parent");
        doc.appendChild(parent);
        Manager manager = mock(Manager.class);
        when(manager.getOptions()).thenReturn(new TransformOptions());
        JobStats jobStats = new JobStats(manager);

        // null map → skip
        jobStats.createAndAppendElement(parent, "a", (Map<String, String>) null);
        assertEquals(0, parent.getChildNodes().getLength());

        // empty map → skip
        jobStats.createAndAppendElement(parent, "b", new HashMap<>());
        assertEquals(0, parent.getChildNodes().getLength());

        // non-null, non-empty map → body executes, child element created
        Map<String, String> opts = new HashMap<>();
        opts.put("PROCESS-MODULE", "test.xqy");
        opts.put("THREAD-COUNT", "4");
        jobStats.createAndAppendElement(parent, "options", opts);
        assertEquals(1, parent.getChildNodes().getLength());
        Node optionsEl = parent.getFirstChild();
        assertEquals(2, optionsEl.getChildNodes().getLength());
    }

    // -------------------------------------------------------------------------
    // createJobElement exitCode branch
    // -------------------------------------------------------------------------

    @Test
    void testCreateJobElementWithExitCode() {
        Manager manager = new Manager();
        manager.options = new TransformOptions();
        manager.exitCode = 0; // non-null Integer
        JobStats jobStats = new JobStats(manager);
        String xml = jobStats.toXmlString();
        assertNotNull(xml);
        assertTrue(xml.contains("exitCode"));
    }

    // -------------------------------------------------------------------------
    // logToServer(String, String) — null contentSourcePool branch
    // -------------------------------------------------------------------------

    @Test
    void testLogToServerStringStringWithNullContentSourcePool() {
        Manager manager = mock(Manager.class);
        when(manager.getOptions()).thenReturn(new TransformOptions());
        when(manager.getContentSourcePool()).thenReturn(null); // contentSourcePool = null
        JobStats jobStats = new JobStats(manager);
        jobStats.logToServer(FOO, BAR); // contentSourcePool == null → return immediately
    }

    // -------------------------------------------------------------------------
    // logToServer(String, String) — non-null contentSource (calls 3-arg version)
    // -------------------------------------------------------------------------

    @Test
    void testLogToServerStringStringWithNonNullContentSource() throws CorbException, RequestException {
        ContentSourcePool csp = mock(ContentSourcePool.class);
        ContentSource contentSource = mock(ContentSource.class);
        Manager manager = mock(Manager.class);
        TransformOptions options = new TransformOptions();
        options.setLogMetricsToServerLog("info");
        when(manager.getOptions()).thenReturn(options);
        when(manager.getContentSourcePool()).thenReturn(csp);
        when(csp.get()).thenReturn(contentSource); // non-null → calls 3-arg logToServer
        Session session = mock(Session.class);
        when(contentSource.newSession()).thenReturn(session);
        when(session.newAdhocQuery(anyString())).thenReturn(mock(AdhocQuery.class));
        JobStats jobStats = new JobStats(manager);
        jobStats.logToServer(FOO, BAR);
        verify(contentSource, times(1)).newSession();
    }

    // -------------------------------------------------------------------------
    // logMetrics — logToConsole=false and JS module branches
    // -------------------------------------------------------------------------

    @Test
    void testLogMetricsWithLogToConsoleFalse() {
        TransformOptions options = new TransformOptions();
        options.setLogMetricsToServerLog("INFO");
        Manager manager = mock(Manager.class);
        when(manager.getOptions()).thenReturn(options);
        when(manager.getContentSourcePool()).thenReturn(null);
        JobStats jobStats = new JobStats(manager);
        assertDoesNotThrow(() -> jobStats.logMetrics("msg", false, false)); // logToConsole=false
    }

    @Test
    void testLogMetricsWithJavaScriptModule() {
        TransformOptions options = new TransformOptions();
        options.setLogMetricsToServerLog("INFO");
        options.setMetricsModule("metrics.sjs|ADHOC"); // JS module
        Manager manager = mock(Manager.class);
        when(manager.getOptions()).thenReturn(options);
        when(manager.getContentSourcePool()).thenReturn(null);
        JobStats jobStats = new JobStats(manager);
        assertDoesNotThrow(() -> jobStats.logMetrics("msg", false, false)); // isJavaScriptModule = true
    }

    // -------------------------------------------------------------------------
    // executeModule(ContentSource, String, String) — JS module and null seq branches
    // -------------------------------------------------------------------------

    @Test
    void testExecuteModuleWithNullResultSequence() throws CorbException, RequestException {
        ContentSourcePool csp = mock(ContentSourcePool.class);
        ContentSource contentSource = mock(ContentSource.class);
        Manager manager = mock(Manager.class);
        when(manager.getContentSourcePool()).thenReturn(csp);
        TransformOptions options = new TransformOptions();
        options.setMetricsDatabase(METRICS_DB);
        when(manager.getOptions()).thenReturn(options);
        when(manager.getRequestForModule(any(), any())).thenReturn(mock(Request.class));
        Session session = mock(Session.class);
        when(csp.get()).thenReturn(contentSource);
        when(contentSource.newSession()).thenReturn(session);
        when(session.submitRequest(any())).thenReturn(null); // seq = null
        JobStats jobStats = new JobStats(manager);
        jobStats.executeModule(FOO);
        // seq is null → finally block skips close (null != seq = false)
        verify(contentSource, times(1)).newSession();
    }

    @Test
    void testExecuteModuleWithResultHavingUri() throws CorbException, RequestException {
        ContentSourcePool csp = mock(ContentSourcePool.class);
        ContentSource contentSource = mock(ContentSource.class);
        Manager manager = mock(Manager.class);
        when(manager.getContentSourcePool()).thenReturn(csp);
        TransformOptions options = new TransformOptions();
        options.setMetricsDatabase(METRICS_DB);
        when(manager.getOptions()).thenReturn(options);
        when(manager.getRequestForModule(any(), any())).thenReturn(mock(Request.class));
        Session session = mock(Session.class);
        when(csp.get()).thenReturn(contentSource);
        when(contentSource.newSession()).thenReturn(session);
        ResultItem resultItem = mock(ResultItem.class);
        when(resultItem.asString()).thenReturn("/metrics/job-001.json");
        ResultSequence seq = mock(ResultSequence.class);
        when(seq.hasNext()).thenReturn(true);
        when(seq.next()).thenReturn(resultItem);
        when(seq.isClosed()).thenReturn(false);
        when(session.submitRequest(any())).thenReturn(seq);
        JobStats jobStats = new JobStats(manager);
        jobStats.executeModule(FOO);
        // uri != null → this.uri was set; seq not closed → seq.close() called
        verify(seq, times(1)).close();
    }

    @Test
    void testExecuteModuleWithJavaScriptModuleAndNullMetrics() throws CorbException, RequestException {
        ContentSourcePool csp = mock(ContentSourcePool.class);
        ContentSource contentSource = mock(ContentSource.class);
        Manager manager = mock(Manager.class);
        when(manager.getContentSourcePool()).thenReturn(csp);
        TransformOptions options = new TransformOptions();
        options.setMetricsDatabase(METRICS_DB);
        options.setMetricsModule("metrics.sjs|ADHOC"); // JS module → isJavaScriptModule = true
        when(manager.getOptions()).thenReturn(options);
        Request request = mock(Request.class);
        when(manager.getRequestForModule(any(), any())).thenReturn(request);
        Session session = mock(Session.class);
        when(csp.get()).thenReturn(contentSource);
        when(contentSource.newSession()).thenReturn(session);
        ResultSequence seq = mock(ResultSequence.class);
        when(seq.hasNext()).thenReturn(false);
        when(seq.isClosed()).thenReturn(true);
        when(session.submitRequest(any())).thenReturn(seq);
        JobStats jobStats = new JobStats(manager);
        jobStats.executeModule(null); // metrics=null → toJSON() called for JS module
        verify(contentSource, times(1)).newSession();
    }

    // -------------------------------------------------------------------------
    // newTemplates — null URL branch (file not found)
    // -------------------------------------------------------------------------

    @Test
    void testNewTemplatesWithNonExistentFile() {
        TransformerFactory tf = XmlUtils.newSecureTransformerFactoryInstance();
        assertThrows(TransformerConfigurationException.class,
            () -> JobStats.newTemplates(tf, "nonexistent.xsl"));
    }

    // -------------------------------------------------------------------------
    // addLongRunningUris — duplicate rank branch (urisWithSameRank != null)
    // -------------------------------------------------------------------------

    @Test
    void testAddLongRunningUrisWithDuplicateRanks() throws ParserConfigurationException {
        Manager manager = new Manager();
        manager.options = new TransformOptions();
        PausableThreadPoolExecutor threadPool = mock(PausableThreadPoolExecutor.class);
        // Two URIs with the same execution time → same rank → urisWithSameRank != null on second
        Map<String, Long> topUris = new LinkedHashMap<>();
        topUris.put("uri-a", 5000L);
        topUris.put("uri-b", 5000L); // same time → same rank
        when(threadPool.getTopUris()).thenReturn(topUris);
        when(threadPool.getFailedUris()).thenReturn(Collections.emptyList());
        JobStats jobStats = new JobStats(manager);
        jobStats.refreshThreadPoolExecutorStats(threadPool);

        Document doc = XmlUtils.newSecureDocumentBuilderFactoryInstance().newDocumentBuilder().newDocument();
        Element parent = doc.createElement("job");
        doc.appendChild(parent);
        jobStats.addLongRunningUris(parent);
        // rankingElement should have been appended (both URIs grouped under same rank)
        assertTrue(parent.hasChildNodes());
    }
}
