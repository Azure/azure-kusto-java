package com.microsoft.azure.kusto.data;

import com.microsoft.azure.kusto.data.auth.ConnectionStringBuilder;
import com.microsoft.azure.kusto.data.exceptions.DataServiceException;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

class ClientTest {

    @ParameterizedTest
    @ValueSource(ints = {301, 302, 307, 308})
    void testNoRedirectsClientFail(int code) throws IOException, URISyntaxException {
        AtomicInteger redirectedRequests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            int responseCode;
            if (path.equals("/redirected")) {
                redirectedRequests.incrementAndGet();
                responseCode = 200;
            } else if (path.equals("/v1/rest/auth/metadata")) {
                responseCode = 404;
            } else {
                responseCode = code;
                exchange.getResponseHeaders().set("Location", "/redirected");
            }
            exchange.sendResponseHeaders(responseCode, -1);
            exchange.close();
        });
        server.start();
        try {
            String cluster = "http://127.0.0.1:" + server.getAddress().getPort();
            Client client = ClientFactory.createClient(ConnectionStringBuilder.createWithAadAccessTokenAuthentication(cluster, "test-token"));
            DataServiceException exception = Assertions.assertThrows(DataServiceException.class, () -> client.executeQuery("db", "table"));
            Assertions.assertTrue(exception.getMessage().contains(Integer.toString(code)));
            Assertions.assertFalse(exception.getMessage().contains("metadata"));
            Assertions.assertEquals(0, redirectedRequests.get());
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @CsvSource({
            "302, /redirected, '{\"error\":{\"code\":\"redirect\"}}'",
            "302, http://untrusted.example.com/redirected, '{\"error\":{\"code\":\"redirect\"}}'",
            "302, http://127.0.0.1:1/redirected, '{\"error\":{\"code\":\"redirect\"}}'",
            "302, /redirected, ''",
            "302, http://untrusted.example.com/redirected, '{}'",
            "307, /redirected, '{}'",
            "307, http://untrusted.example.com/redirected, ''"
    })
    void testStreamingQueryRedirectOnlyFollowsSameOrigin(int status, String location, String redirectBody) throws Exception {
        AtomicInteger redirectedRequests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
            int responseCode;
            if (path.equals("/redirected")) {
                redirectedRequests.incrementAndGet();
                exchange.getResponseHeaders().set("Content-Encoding", "identity");
                responseCode = 200;
            } else if (path.equals("/v1/rest/auth/metadata")) {
                responseCode = 404;
            } else {
                responseCode = status;
                exchange.getResponseHeaders().set("Location", location);
                body = redirectBody.getBytes(StandardCharsets.UTF_8);
            }
            exchange.sendResponseHeaders(responseCode, body.length == 0 ? -1 : body.length);
            if (body.length > 0) {
                exchange.getResponseBody().write(body);
            }
            exchange.close();
        });
        server.start();
        try {
            String cluster = "http://localhost:" + server.getAddress().getPort();
            StreamingClient client = ClientFactory.createStreamingClient(ConnectionStringBuilder.createWithAadAccessTokenAuthentication(cluster, "test-token"));
            ClientRequestProperties properties = new ClientRequestProperties();
            properties.setOption(ClientRequestProperties.OPTION_CLIENT_MAX_REDIRECT_COUNT, 1);
            if (location.startsWith("/")) {
                client.executeStreamingQuery("db", "table", properties).close();
                Assertions.assertEquals(1, redirectedRequests.get());
            } else {
                DataServiceException e = Assertions.assertThrows(DataServiceException.class,
                        () -> client.executeStreamingQuery("db", "table", properties));
                Assertions.assertTrue(e.getMessage().contains("different origin"), e.getMessage());
                Assertions.assertTrue(e.isPermanent());
                Assertions.assertEquals(0, redirectedRequests.get());
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void testResolveRedirectUriOnlyAllowsSameOrigin() throws IOException {
        URL https = new URL("https://cluster.kusto.windows.net/v1/rest/query");
        Assertions.assertEquals("https://cluster.kusto.windows.net/other", BaseClient.resolveRedirectUri(https, "/other").toString());
        Assertions.assertEquals("https://cluster.kusto.windows.net/v1/rest/query?route=one", BaseClient.resolveRedirectUri(https, "?route=one").toString());
        Assertions.assertEquals("https://cluster.kusto.windows.net/v1/rest/other?a=b", BaseClient.resolveRedirectUri(https, "other?a=b").toString());
        Assertions.assertEquals("https://CLUSTER.kusto.windows.net:443/other",
                BaseClient.resolveRedirectUri(https, "https://CLUSTER.kusto.windows.net:443/other").toString());
        for (String location : new String[] {
                "http://cluster.kusto.windows.net/other",
                "https://other.kusto.windows.net/other",
                "https://cluster.kusto.windows.net:8443/other",
                "//attacker.example.com/other",
                "file:///etc/passwd",
                "",
                " "}) {
            Assertions.assertTrue(Assertions.assertThrows(DataServiceException.class, () -> BaseClient.resolveRedirectUri(https, location), location)
                    .isPermanent(), location);
        }
    }

    @Test
    void testResolveRedirectUriMatchesIpv6ZoneCaseSensitively() throws IOException {
        URL original = new URL("https://[2001:DB8::1%25Scope]/query");
        String sameOrigin = "https://[2001:db8::1%25Scope]/other";
        Assertions.assertEquals(sameOrigin, BaseClient.resolveRedirectUri(original, sameOrigin).toString());
        DataServiceException e = Assertions.assertThrows(DataServiceException.class,
                () -> BaseClient.resolveRedirectUri(original, "https://[2001:db8::1%25scope]/other"));
        Assertions.assertTrue(e.isPermanent());
    }

    @Test
    @DisplayName("test url parsing")
    void testUrlParsing() throws URISyntaxException {
        Map<String, String> tests = new HashMap<>();
        tests.put("https://kusto.test.com", "https://kusto.test.com");
        tests.put("https://kusto.test.com/", "https://kusto.test.com");
        tests.put("https://kusto.test.com/test", "https://kusto.test.com/test");
        tests.put("https://kusto.test.com:4242", "https://kusto.test.com:4242");
        tests.put("https://kusto.test.com:4242/", "https://kusto.test.com:4242");
        tests.put("https://kusto.test.com:4242/test", "https://kusto.test.com:4242/test");
        tests.put("https://kusto.test.com;fed=true", "https://kusto.test.com");
        tests.put("https://kusto.test.com/;fed=true", "https://kusto.test.com");
        tests.put("https://kusto.test.com/test;fed=true", "https://kusto.test.com/test");
        tests.put("https://kusto.test.com:4242;fed=true", "https://kusto.test.com:4242");
        tests.put("https://kusto.test.com:4242/;fed=true", "https://kusto.test.com:4242");
        tests.put("https://kusto.test.com:4242/test;fed=true", "https://kusto.test.com:4242/test");
        tests.put("https://ade.loganalytics.io/subscriptions/da45f7ac-97c0-4fff-ac66-3b6810eb4f65/resourcegroups/some_resource_group/providers/microsoft" +
                ".operationalinsights/workspaces/some_workspace",
                "https://ade.loganalytics.io/subscriptions/da45f7ac-97c0-4fff-ac66-3b6810eb4f65/resourcegroups/some_resource_group/providers/microsoft" +
                        ".operationalinsights/workspaces/some_workspace");
        tests.put("https://ade.loganalytics.io/subscriptions/da45f7ac-97c0-4fff-ac66-3b6810eb4f65/resourcegroups/some_resource_group/providers/microsoft" +
                ".operationalinsights/workspaces/some_workspace/",
                "https://ade.loganalytics.io/subscriptions/da45f7ac-97c0-4fff-ac66-3b6810eb4f65" +
                        "/resourcegroups/some_resource_group/providers/microsoft" +
                        ".operationalinsights/workspaces/some_workspace");
        tests.put("https://ade.loganalytics.io:4242/subscriptions/da45f7ac-97c0-4fff-ac66-3b6810eb4f65/resourcegroups/some_resource_group/providers/microsoft" +
                ".operationalinsights/workspaces/some_workspace/",
                "https://ade.loganalytics.io:4242/subscriptions/da45f7ac-97c0-4fff-ac66-3b6810eb4f65" +
                        "/resourcegroups/some_resource_group/providers/microsoft" +
                        ".operationalinsights/workspaces/some_workspace");
        tests.put("https://ade.loganalytics.io:4242/subscriptions/da45f7ac-97c0-4fff-ac66-3b6810eb4f65/resourcegroups/some_resource_group/providers/microsoft" +
                ".operationalinsights/workspaces/some_workspace/;fed=true",
                "https://ade.loganalytics.io:4242/subscriptions/da45f7ac-97c0-4fff-ac66" +
                        "-3b6810eb4f65" +
                        "/resourcegroups/some_resource_group/providers/microsoft" +
                        ".operationalinsights/workspaces/some_workspace");
        tests.put("https://kusto.aria.microsoft.com", "https://kusto.aria.microsoft.com");
        tests.put("https://kusto.aria.microsoft.com/", "https://kusto.aria.microsoft.com");
        tests.put("https://kusto.aria.microsoft.com/;fed=true", "https://kusto.aria.microsoft.com");

        for (Map.Entry<String, String> entry : tests.entrySet()) {
            ClientImpl client = new ClientImpl(ConnectionStringBuilder.createWithAadAccessTokenAuthentication(entry.getKey(), "test"));
            Assertions.assertEquals(entry.getValue(), client.getClusterUrl());
        }
    }
}
