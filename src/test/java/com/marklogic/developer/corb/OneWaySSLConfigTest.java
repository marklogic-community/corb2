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

import com.marklogic.developer.TestHandler;
import com.marklogic.developer.corb.util.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import java.security.KeyManagementException;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

import static com.marklogic.developer.corb.Options.*;
import static com.marklogic.developer.corb.TestUtils.clearSystemProperties;

class OneWaySSLConfigTest {

    private static final Logger LOG = Logger.getLogger(OneWaySSLConfigTest.class.getName());
    private static final Logger SSL_CONFIG_LOG = Logger.getLogger(AbstractSSLConfig.class.getName());
    private static final String MISSING_SSL_PROPS_MSG = "Property SSL-PROPERTIES-FILE not present";
    private final TestHandler testHandler = new TestHandler();

    @BeforeEach
    void setUp() {
        clearSystemProperties();
        testHandler.clear();
        SSL_CONFIG_LOG.addHandler(testHandler);
    }

    @AfterEach
    void tearDown() {
        SSL_CONFIG_LOG.removeHandler(testHandler);
        testHandler.clear();
        clearSystemProperties();
    }

    private long countMissingPropertyLogs() {
        return testHandler.getLogRecords().stream()
            .filter(r -> r.getLevel() == Level.INFO && MISSING_SSL_PROPS_MSG.equals(r.getMessage()))
            .count();
    }

    @Test
    void getSSLContext() {
        try {
            SSLConfig instance = new OneWaySSLConfig();
            SSLContext context = instance.getSSLContext();
            assertNotNull(context);
        } catch (NoSuchAlgorithmException | KeyManagementException ex) {
            LOG.log(Level.SEVERE, null, ex);
            fail();
        }
    }

    @Test
    void testMissingSslPropertiesFileLoggedOnlyOnceAcrossRepeatedCalls() throws Exception {
        SSLConfig instance = new OneWaySSLConfig();
        instance.getSSLContext();
        instance.getSSLContext();
        instance.getSSLContext();

        assertEquals(1L, countMissingPropertyLogs());
    }

    @Test
    void testMissingSslPropertiesFileLoggedOnlyOnceConcurrently() throws Exception {
        int threads = 8;
        SSLConfig instance = new OneWaySSLConfig();
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < threads; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    try {
                        start.await(5, TimeUnit.SECONDS);
                        instance.getSSLContext();
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (Future<?> future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }

        assertEquals(1L, countMissingPropertyLogs());
    }

    @Test
    void testMissingSslPropertiesFileLoggedOncePerInstance() throws Exception {
        SSLConfig first = new OneWaySSLConfig();
        SSLConfig second = new TrustAnyoneSSLConfig();
        first.getSSLContext();
        first.getSSLContext();
        second.getSSLContext();
        second.getSSLContext();

        assertEquals(2L, countMissingPropertyLogs());
    }

    @Test
    void testConfiguredSslPropertiesFileDoesNotLogMissingProperty() throws Exception {
        Properties props = new Properties();
        props.setProperty(SSL_PROPERTIES_FILE, "src/test/resources/SSL.properties");
        SSLConfig instance = new OneWaySSLConfig();
        instance.setProperties(props);
        instance.getSSLContext();
        instance.getSSLContext();

        assertEquals(0L, countMissingPropertyLogs());
    }

    @Test
    void testSetPropertiesResetsOnlyForNewPropertiesInstance() throws Exception {
        SSLConfig instance = new OneWaySSLConfig();
        Properties firstProps = new Properties();
        instance.setProperties(firstProps);
        instance.getSSLContext();
        // Re-passing the same Properties reference should not re-log.
        instance.setProperties(firstProps);
        instance.getSSLContext();
        assertEquals(1L, countMissingPropertyLogs());

        // Passing a distinct Properties instance resets so the new config logs once.
        Properties secondProps = new Properties();
        instance.setProperties(secondProps);
        instance.getSSLContext();
        instance.getSSLContext();
        assertEquals(2L, countMissingPropertyLogs());
    }

    @Test
    void testGetTrustManagers() {
        OneWaySSLConfig instance = new OneWaySSLConfig();
        Properties properties = new Properties();
        properties.setProperty(SSL_TRUSTSTORE, FileUtils.getFile("keystore.jks").getAbsolutePath());

        instance.setProperties(properties);
        try {
            TrustManager[] trustManagers = instance.getTrustManagers();
            assertNotNull(trustManagers);
        } catch (Exception e) {
            fail();
        }
    }

    @Test
    void testGetTrustManagersWrongType() {
        OneWaySSLConfig instance = new OneWaySSLConfig();
        Properties properties = new Properties();
        properties.setProperty(SSL_TRUSTSTORE, FileUtils.getFile("keystore.jks").getAbsolutePath());
        properties.setProperty(SSL_TRUSTSTORE_TYPE, "notjks");
        instance.setProperties(properties);
        TrustManager[] trustManagers = null;
        try {
            trustManagers = instance.getTrustManagers();
            fail("should have had a problem with the truststore type");
        } catch (Exception e) {

        }
        assertNull(trustManagers);
    }

}
