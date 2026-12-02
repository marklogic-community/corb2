/*
 * Copyright (c) 2004-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * The use of the Apache License does not indicate that this project is
 * affiliated with the Apache Software Foundation.
 */
package com.marklogic.developer.corb;

import com.marklogic.developer.TestHandler;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.*;

import com.marklogic.xcc.ContentSource;
import com.marklogic.xcc.Request;
import com.marklogic.xcc.RequestOptions;
import com.marklogic.xcc.ResultSequence;
import com.marklogic.xcc.SecurityOptions;
import com.marklogic.xcc.Session;
import com.marklogic.xcc.exceptions.RequestException;
import static com.marklogic.developer.corb.TestUtils.clearFile;
import com.marklogic.developer.corb.util.StringUtils;
import com.marklogic.xcc.AdhocQuery;
import com.marklogic.xcc.ModuleInvoke;
import com.marklogic.xcc.ResultItem;
import com.marklogic.xcc.types.XdmItem;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.security.KeyManagementException;
import java.security.NoSuchAlgorithmException;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * The class {@code ModuleExecutorTest} contains tests for the class
 * <code>{@link ModuleExecutor}</code>.
 *
 * @author matthew.heckel
 */
class ModuleExecutorTest {

    private final TestHandler testLogger = new TestHandler();
    private static final Logger LOG = Logger.getLogger(ModuleExecutor.class.getName());
    public static final String XCC_CONNECTION_URI = "xcc://marklogic-corb-admin:marklogic-corb-admin-password@localhost:8223/marklogic-corb-content";
    public static final String OPTIONS_FILE = "src/test/resources/helloWorld.properties";
    public static final String EXPORT_FILE_NAME = "src/test/resources/helloWorld.txt";
    public static final String PROCESS_MODULE = "src/test/resources/transform2.xqy|ADHOC";
    private static final String FOO = "foo";
    private static final ByteArrayOutputStream outContent = new ByteArrayOutputStream();
    private static final ByteArrayOutputStream errContent = new ByteArrayOutputStream();
    private static final PrintStream systemOut = System.out;
    private static final PrintStream systemErr = System.err;

    private static void clearSystemProperties() {
		TestUtils.clearSystemProperties();
	    System.setProperty(Options.XCC_CONNECTION_RETRY_LIMIT, "0");
	    System.setProperty(Options.XCC_CONNECTION_RETRY_INTERVAL, "0");
	}

    @BeforeEach
    void setUp() {
        clearSystemProperties();
        LOG.addHandler(testLogger);
        System.setOut(new PrintStream(outContent));
        System.setErr(new PrintStream(errContent));
    }

    @AfterEach
    void tearDown() {
        // Add additional tear down code here
        clearSystemProperties();
        System.setOut(systemOut);
        System.setErr(systemErr);
    }

    @Test
    void testModuleExecutor1() {
        clearSystemProperties();
        ModuleExecutor result = new ModuleExecutor();
        assertNotNull(result);
    }

    private Properties loadProperties(URL filePath) throws IOException {
        Properties prop = new Properties();
        try (InputStream input = filePath.openStream()) {
            // load a properties file
            prop.load(input);
        }
        return prop;
    }

    @Test
    void testGetContentSource1() {
        clearSystemProperties();
        System.setProperty(Options.OPTIONS_FILE, OPTIONS_FILE);
        System.setProperty(Options.EXPORT_FILE_NAME, EXPORT_FILE_NAME);
        ModuleExecutor executor = this.buildModuleExecutorAndLoadProperties();
        assertNotNull(executor);
        ContentSourcePool result = executor.getContentSourcePool();

        assertNotNull(result);
    }

    @Test
    void testLogOptions() {
        testLogger.clear();
        try {
            ModuleExecutor instance = getMockModuleExecutorWithEmptyResults();
            instance.logOptions();
            List<LogRecord> records = testLogger.getLogRecords();
            assertEquals(3, records.size());
        } catch (RequestException|CorbException ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    protected static String getOption(String argVal, String propName, Properties properties) {
        if (StringUtils.isNotBlank(argVal)) {
            return argVal.trim();
        } else if (StringUtils.isNotBlank(System.getProperty(propName))) {
            return System.getProperty(propName).trim();
        } else if (StringUtils.isNotBlank(properties.getProperty(propName))) {
            return properties.getProperty(propName).trim();
        }
        return null;
    }

    @Test
    void testGetOption1() {
        clearSystemProperties();
        String argVal = "";
        String propName = Options.URIS_MODULE;
        ModuleExecutor executor;
        try {
            executor = this.buildModuleExecutorAndLoadProperties();
            assertNotNull(executor);
            String result = getOption(argVal, propName, executor.getProperties());
            assertNotNull(result);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testGetOption2() {
        clearSystemProperties();
        System.setProperty(Options.URIS_MODULE, "helloWorld-selector.xqy");
        String argVal = "";
        String propName = Options.URIS_MODULE;
        Properties props = new Properties();

        String result = getOption(argVal, propName, props);

        assertNotNull(result);
    }

    @Test
    void testGetOption3() {
        clearSystemProperties();
        String argVal = Options.URIS_MODULE;
        String propName = "";
        Properties props = new Properties();

        String result = getOption(argVal, propName, props);

        assertNotNull(result);
    }

    @Test
    void testGetOptions1() {
        try {
            clearSystemProperties();
            ModuleExecutor executor = this.buildModuleExecutorAndLoadProperties();
            assertNotNull(executor);
            TransformOptions result = executor.getOptions();

            assertNotNull(result);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testGetProperties1() {
        try {
            clearSystemProperties();
            System.setProperty(Options.OPTIONS_FILE, OPTIONS_FILE);
            ModuleExecutor executor = this.buildModuleExecutorAndLoadProperties();
            assertNotNull(executor);
            Properties result = executor.getProperties();

            assertNotNull(result);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testGetProperty1() {
        try {
            clearSystemProperties();
            String key = "systemProperty";
            System.setProperty(key, "hellowWorld");
            ModuleExecutor executor = this.buildModuleExecutorAndLoadProperties();
            assertNotNull(executor);
            executor.csp = new DefaultContentSourcePool();
            executor.options = new TransformOptions();
            String result = executor.getProperty(key);

            assertNotNull(result);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testGetProperty2() {
        try {
            clearSystemProperties();
            ModuleExecutor executor = this.buildModuleExecutorAndLoadProperties();
            assertNotNull(executor);
            executor.csp = new DefaultContentSourcePool();
            executor.options = new TransformOptions();
            String key = Options.PROCESS_TASK;

            String result = executor.getProperty(key);

            assertNotNull(result);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testGetValueAsBytes1() {
        clearSystemProperties();
        System.setProperty(Options.EXPORT_FILE_NAME, "src/test/resources/testGetValueAsBytes_1.txt");
        System.setProperty(Options.OPTIONS_FILE, OPTIONS_FILE);
        System.setProperty(Options.PROCESS_MODULE, "src/test/resources/transform2.xqy|ADHOC");
        Properties props = getProperties();

        try {
            String[] args = {props.getProperty(Options.XCC_CONNECTION_URI)};
            ModuleExecutor executor = getMockModuleExecutorWithEmptyResults();
            executor.init(args);
            byte[] report = null;
            try (ResultSequence resSeq = run(executor)) {
                ResultItem resultItem = resSeq.next();
                if (resultItem != null) {
                    XdmItem item = resultItem.getItem();
                    if (item != null) {
                        report = AbstractTask.getValueAsBytes(item);
                    }
                }
            }

            assertNotNull(report);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testMain1() {

        clearSystemProperties();
        System.setProperty(Options.OPTIONS_FILE, OPTIONS_FILE);
        System.setProperty(Options.PROCESS_MODULE, PROCESS_MODULE);
        System.setProperty(Options.EXPORT_FILE_NAME, EXPORT_FILE_NAME);
        String[] args = new String[]{};
        try {
            ModuleExecutor executor = getMockModuleExecutorWithEmptyResults();
            executor.init(args);
            executor.run();

            File report = new File(EXPORT_FILE_NAME);
            boolean fileExists = report.exists();
            clearFile(report);
            assertTrue(fileExists);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testNewTrustAnyoneDefaultOptions() {
        try {
            SecurityOptions result = new TrustAnyoneSSLConfig().getSecurityOptions();
            assertNotNull(result);
            assertNotNull(result.getEnabledProtocols());
            assertNull(result.getEnabledCipherSuites());
        } catch (NoSuchAlgorithmException | KeyManagementException ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testPrepareContentSource() {
        clearSystemProperties();
        try {
            ModuleExecutor executor = this.buildModuleExecutorAndLoadProperties();
            assertNotNull(executor);
            assertNotNull(executor.csp);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testProcessResult() {
        clearSystemProperties();
        ModuleExecutor executor = new MockModuleExecutorCannotWrite();
        ResultSequence seq = null;
        assertThrows(CorbException.class, () -> executor.processResult(seq));
    }

    @Test
    void testProcessResultReturnsTrueWhenResultsAreWritten() throws CorbException {
        ModuleExecutor executor = new ModuleExecutor();
        ResultSequence seq = mock(ResultSequence.class);
        when(seq.hasNext()).thenReturn(false);

        assertEquals("true", executor.processResult(seq));
    }

    @Test
    void testWriteToFileSkipsWhenExportFileNameIsBlank() throws IOException {
        File tempDir = TestUtils.createTempDirectory();
        ModuleExecutor executor = createExecutorWithExport(tempDir.getAbsolutePath(), "");
        ResultSequence seq = mock(ResultSequence.class);
        when(seq.hasNext()).thenReturn(true, false);
        ResultItem item = mock(ResultItem.class);
        XdmItem xdmItem = mock(XdmItem.class);
        when(seq.next()).thenReturn(item);
        when(item.getItem()).thenReturn(xdmItem);
        when(xdmItem.asString()).thenReturn("hello");

        executor.writeToFile(seq);

        File[] children = tempDir.listFiles();
        assertNotNull(children);
        assertEquals(0, children.length);
    }

    @Test
    void testWriteToFileCreatesParentDirectoryAndWritesResults() throws IOException {
        clearSystemProperties();
        File tempDir = TestUtils.createTempDirectory();
        ModuleExecutor executor = createExecutorWithExport(tempDir.getAbsolutePath(), "nested/deep/report.txt");
        ResultSequence seq = mock(ResultSequence.class);
        when(seq.hasNext()).thenReturn(true, false);
        ResultItem item = mock(ResultItem.class);
        XdmItem xdmItem = mock(XdmItem.class);
        when(seq.next()).thenReturn(item);
        when(item.getItem()).thenReturn(xdmItem);
        when(xdmItem.asString()).thenReturn("hello");

        executor.writeToFile(seq);

        File output = new File(tempDir, "nested/deep/report.txt");
        assertTrue(output.exists());
        File parentDir = output.getParentFile();
        assertNotNull(parentDir);
        assertTrue(parentDir.isDirectory());
    }

    @Test
    void testGetPropertyPrefersSystemValueOverPropertiesFile() {
        clearSystemProperties();
        String key = "custom.property";
        String value = "system-value";
        System.clearProperty(key);
        System.setProperty(key, value);
        ModuleExecutor executor = new ModuleExecutor();
        executor.properties = new Properties();
        executor.properties.setProperty(key, "file-value");

        assertEquals(value, executor.getProperty(key));
        System.clearProperty(key);
    }

    @Test
    void testGetPropertyUsesPropertiesFileWhenSystemValueBlank() {
        clearSystemProperties();
        String key = "custom.property";
        System.clearProperty(key);
        ModuleExecutor executor = new ModuleExecutor();
        executor.properties = new Properties();
        executor.properties.setProperty(key, "file-value");

        assertEquals("file-value", executor.getProperty(key));
        System.clearProperty(key);
    }

    @Test
    void testRun1() {
        clearSystemProperties();
        System.setProperty(Options.OPTIONS_FILE, OPTIONS_FILE);
        System.setProperty(Options.PROCESS_MODULE, PROCESS_MODULE);
        System.setProperty(Options.EXPORT_FILE_NAME, EXPORT_FILE_NAME);
        String[] args = {};
        testRun(args);
    }

    @Test
    void testRun2() {
        clearSystemProperties();
        String[] args = {
            XCC_CONNECTION_URI,
            PROCESS_MODULE,
            "",
            "",
            "",
            EXPORT_FILE_NAME
        };
        testRun(args);
    }

    @Test
    void testRun3() {
        clearSystemProperties();
        String[] args = {};
        System.setProperty(Options.XCC_CONNECTION_URI, XCC_CONNECTION_URI);
        System.setProperty(Options.PROCESS_MODULE, PROCESS_MODULE);
        System.setProperty(Options.DECRYPTER, "com.marklogic.developer.corb.JasyptDecrypter");
        System.setProperty(Options.JASYPT_PROPERTIES_FILE, "src/test/resources/jasypt.properties");
        System.setProperty("PROCESS-MODULE.foo", "bar");
        System.setProperty(Options.EXPORT_FILE_NAME, EXPORT_FILE_NAME);
        testRun(args);
    }

    public static void testRun(String[] args) {
        try {
            ModuleExecutor executor = getMockModuleExecutorWithEmptyResults();
            executor.init(args);
            executor.run();

            String reportPath = executor.getProperty(Options.EXPORT_FILE_NAME);
            File report = new File(reportPath);
            boolean fileExists = report.exists();
            clearFile(report);
            assertTrue(fileExists);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testRunInlineEmpty() {
        clearSystemProperties();
        String[] args = {};
        System.setProperty(Options.XCC_CONNECTION_URI, XCC_CONNECTION_URI);
        System.setProperty(Options.PROCESS_MODULE, "INLINE-XQUERY|");
        System.setProperty(Options.EXPORT_FILE_NAME, EXPORT_FILE_NAME);
        try {
            ModuleExecutor executor = getMockModuleExecutorWithEmptyResults();
            executor.init(args);
            assertThrows(IllegalStateException.class, executor::run);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            if (ex instanceof IllegalStateException) {
                throw (IllegalStateException) ex;
            }
        }
    }

    @Test
    void testRunAdhocIsEmpty() {
        try {
            File emptyModule = File.createTempFile("emptyModule", "txt");
            emptyModule.deleteOnExit();
            clearSystemProperties();
            String[] args = {};
            System.setProperty(Options.XCC_CONNECTION_URI, XCC_CONNECTION_URI);
            System.setProperty(Options.PROCESS_MODULE, emptyModule.getAbsolutePath() + "|ADHOC");
            System.setProperty(Options.EXPORT_FILE_NAME, EXPORT_FILE_NAME);
            ModuleExecutor executor = getMockModuleExecutorWithEmptyResults();
            executor.init(args);
            assertThrows(IllegalStateException.class, executor::run);
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            if (ex instanceof IllegalStateException) {
                throw (IllegalStateException) ex;
            }
        }
    }

    @Test
    void testSetProperties1() {
        try {
            clearSystemProperties();
            System.setProperty(Options.OPTIONS_FILE, OPTIONS_FILE);
            ModuleExecutor executor = this.buildModuleExecutorAndLoadProperties();
            assertNotNull(executor);
            Map<Object, Object> props = executor.getProperties();

            assertNotNull(props);
            assertFalse(props.isEmpty());
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
        }
    }

    private ModuleExecutor createExecutorWithExport(String exportDir, String exportFileName) {
        ModuleExecutor executor = new ModuleExecutor();
        executor.properties = new Properties();
        executor.properties.setProperty(Options.EXPORT_FILE_DIR, exportDir);
        executor.properties.setProperty(Options.EXPORT_FILE_NAME, exportFileName);
        return executor;
    }

    private Properties getProperties() {
        Properties properties = new Properties();
        String propFileLocation = System.getProperty(Options.OPTIONS_FILE);
        if (StringUtils.isEmpty(propFileLocation)) {
            propFileLocation = OPTIONS_FILE;
        }
        File propFile = new File(propFileLocation);
        try {
            URL url = propFile.toURI().toURL();
            properties = loadProperties(url);
        } catch (IOException ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
        return properties;
    }

    private ModuleExecutor buildModuleExecutorAndLoadProperties() {
        ModuleExecutor executor = null;
        Properties props = getProperties();
        try {
            executor = getMockModuleExecutorWithEmptyResults();
            executor.init(new String[0], props);
            return executor;
        } catch (CorbException | RequestException ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
        return executor;
    }

    private static ResultSequence run(ModuleExecutor executor) throws CorbException {
        ResultSequence res;
        RequestOptions opts = new RequestOptions();
        opts.setCacheResult(false);
        ContentSource contentSource = executor.csp.get();
        if (contentSource == null) {
            throw new CorbException("Unable to obtain ContentSource from pool");
        }
        try (Session session = contentSource.newSession()) {
            Request req;
            TransformOptions options = executor.getOptions();
            Properties properties = executor.getProperties();

            List<String> propertyNames = new ArrayList<>(properties.stringPropertyNames());
            propertyNames.addAll(System.getProperties().stringPropertyNames());

            String queryPath = options.getProcessModule().substring(0, options.getProcessModule().indexOf('|'));

            String adhocQuery = AbstractManager.getAdhocQuery(queryPath);
            if (StringUtils.isEmpty(adhocQuery)) {
                throw new IllegalStateException(
                        "Unable to read adhoc query " + queryPath
                        + " from classpath or filesystem");
            }
            req = session.newAdhocQuery(adhocQuery);
            for (String propName : propertyNames) {
                if (propName.startsWith(Options.PROCESS_MODULE + '.')) {
                    String varName = propName.substring((Options.PROCESS_MODULE + '.').length());
                    String value = properties.getProperty(propName);
                    if (value != null) {
                        req.setNewStringVariable(varName, value);
                    }
                }
            }
            req.setOptions(opts);
            res = session.submitRequest(req);

        } catch (RequestException exc) {
            throw new CorbException("While invoking XQuery Module", exc);
        }
        return res;
    }

    @Test
    void testMainNullArgs() {
        String[] args = null;
        int exitCode = ModuleExecutor.run(args);
        assertEquals(1, exitCode);
    }

    @Test
    void testMainEmptyArgs() {
        String[] args = new String[]{};
        int exitCode = ModuleExecutor.run(args);
        assertEquals(1, exitCode);
    }

    @Test
    void testInitStringArrNullProperties() {
        String[] args = null;
        Properties props = null;
        ModuleExecutor instance = new ModuleExecutor();
        assertThrows(CorbException.class, () -> instance.init(args, props));
    }

    @Test
    void testInitStringArrEmptyProperties() {
        clearSystemProperties();
        String[] args = null;
        Properties props = new Properties();
        ModuleExecutor instance = new ModuleExecutor();
        assertThrows(CorbException.class, () -> instance.init(args, props));
    }

    @Test
    void testInitOptionsMissingPROCESSMODULE() {
        String[] args = new String[]{};
        clearSystemProperties();
        ModuleExecutor instance = new ModuleExecutor();
        assertThrows(CorbException.class, () -> instance.initOptions(args));
    }

    @Test
    void testInitOptions() {
        try {
            String exportDir = TestUtils.createTempDirectory().toString();
            String[] args = new String[]{FOO, "processModule", "", "", exportDir};
            ModuleExecutor instance = new ModuleExecutor();
            instance.initOptions(args);
            assertEquals(exportDir, instance.properties.getProperty(Options.EXPORT_FILE_DIR));
        } catch (CorbException | IOException ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testInitOptionsExportDirDoesNotExist() {
        String exportDir = "does/not/exist";
        String[] args = new String[]{FOO, "processModule", "", "", exportDir};
        ModuleExecutor instance = new ModuleExecutor();
        assertThrows(IllegalArgumentException.class, () -> instance.initOptions(args));
    }

    @Test
    void testUsage() {
        AbstractManager aManager = new AbstractManagerTest.AbstractManagerImpl();
        aManager.usage();
        String aManagerUsage = outContent.toString();
        outContent.reset();

        ModuleExecutor instance = new ModuleExecutor();
        instance.usage();

        assertNotNull(errContent.toString());
        assertTrue(outContent.toString().contains(aManagerUsage));
    }

    @Test
    void testRunNullContentSource() {
        ModuleExecutor instance = new ModuleExecutor();
        assertThrows(NullPointerException.class, instance::run);
    }

    @Test
    void testGetProperty() {
        String key = "getPropertyKeyDoesNotExist";
        ModuleExecutor instance = new ModuleExecutor();
        String result = instance.getProperty(key);
        assertNull(result);
    }

    @Test
    void testCustomProcessResults() {
        try {
            String[] args = {"xcc://user:pass@localhost:8000", "module.xqy"};
            ModuleExecutor instance = getMockModuleExecutorCustomProcessResults();
            instance.init(args);
            instance.run();
            MockModuleExecutorResults moduleExecutor = (MockModuleExecutorResults) instance;
            assertFalse(moduleExecutor.results.isEmpty());
            assertEquals(2, moduleExecutor.results.size());
        } catch (Exception ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    public static ModuleExecutor getMockModuleExecutorCustomProcessResults() throws RequestException, CorbException {
        MockModuleExecutorResults manager = spy(new MockModuleExecutorResults());
        ContentSourcePool contentSourcePool = getMockContentSourceManager();
		when(manager.createContentSourcePool()).thenReturn(contentSourcePool);
        return manager;
    }

    public static ModuleExecutor getMockModuleExecutorWithEmptyResults() throws RequestException, CorbException {
        ModuleExecutor manager = spy(new ModuleExecutor());
        ContentSourcePool contentSourcePool = getMockContentSourceManager();
		when(manager.createContentSourcePool()).thenReturn(contentSourcePool);
        return manager;
    }

    public static ContentSourcePool getMockContentSourceManager() throws RequestException,CorbException {
    		ContentSourcePool contentSourcePool = mock(ContentSourcePool.class);
        ContentSource contentSource = mock(ContentSource.class);
        Session session = mock(Session.class);
        ModuleInvoke moduleInvoke = mock(ModuleInvoke.class);
        AdhocQuery adhocQuery = mock(AdhocQuery.class);

        ResultSequence res = mock(ResultSequence.class);
        ResultItem resultItem = mock(ResultItem.class);
        ResultItem uriCountResult = mock(ResultItem.class);
        XdmItem batchRefItem = mock(XdmItem.class);
        XdmItem exampleValue = mock(XdmItem.class);
        XdmItem uriCount = mock(XdmItem.class);

        when(contentSourcePool.get()).thenReturn(contentSource);
        when(contentSourcePool.available()).thenReturn(true);
        when(contentSource.newSession()).thenReturn(session);
        when(contentSource.newSession(any())).thenReturn(session);
        when(session.newModuleInvoke(anyString())).thenReturn(moduleInvoke).thenReturn(moduleInvoke);
        when(session.newAdhocQuery(anyString())).thenReturn(adhocQuery);

        when(session.submitRequest(any())).thenReturn(res);
        //First, return false when registerInfo() is calling.
        when(res.hasNext()).thenReturn(Boolean.FALSE).thenReturn(Boolean.TRUE).thenReturn(Boolean.TRUE).thenReturn(Boolean.FALSE);
        when(res.next()).thenReturn(resultItem).thenReturn(uriCountResult).thenReturn(resultItem).thenReturn(null);

        when(resultItem.getItem()).thenReturn(batchRefItem).thenReturn(exampleValue);
        when(uriCountResult.getItem()).thenReturn(uriCount);

        when(batchRefItem.asString()).thenReturn("batchRefVal");
        when(exampleValue.asString()).thenReturn(FOO);
        when(uriCount.asString()).thenReturn("1");

        return contentSourcePool;
    }

    private static class MockModuleExecutorCannotWrite extends ModuleExecutor {

        @Override
        protected void writeToFile(ResultSequence seq) throws IOException {
            super.writeToFile(seq);
            throw new IOException("Throwing exception in order to test branch coverage");
        }
    }

    private static class MockModuleExecutorResults extends ModuleExecutor {

        private final List<String> results = new ArrayList<>();

        @Override
        protected void writeToFile(ResultSequence res) {
            while (res.hasNext()) {
                results.add(res.next().getItem().asString());
            }
        }
    }

}
