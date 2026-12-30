package com.microsoft.azure.kusto.data;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.microsoft.azure.kusto.data.auth.CloudInfo;
import com.microsoft.azure.kusto.data.auth.ConnectionStringBuilder;
import com.microsoft.azure.kusto.data.auth.endpoints.KustoTrustedEndpoints;
import com.microsoft.azure.kusto.data.exceptions.KustoClientInvalidConnectionStringException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

/**
 * End-to-end (in-memory) check that a query client never attaches a bearer token to a request whose destination is not a
 * trusted Kusto endpoint. The "server" is a fake {@link HttpClient} that records every request; no network is used and the
 * credential returns a synthetic token.
 */
public class EndpointHostValidationTest {
    private static final String SYNTHETIC_TOKEN = "synthetic-token-not-a-secret";

    private boolean originalValidation;

    @BeforeEach
    void setUp() {
        originalValidation = KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation;
        KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation = true;
    }

    @AfterEach
    void tearDown() {
        KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation = originalValidation;
    }

    @Test
    @DisplayName("Control: a plainly untrusted host is rejected before any token is attached")
    void untrustedParsableHost_noTokenSent() throws URISyntaxException {
        String untrustedHost = "unknown-" + UUID.randomUUID() + ".example.com";
        RecordingHttpClient server = new RecordingHttpClient();

        Exception ex = runQuery("https://" + untrustedHost, server);

        Assertions.assertNotNull(ex, "query against an untrusted host should fail");
        assertNoTokenSentTo(untrustedHost, server);
    }

    @Test
    @DisplayName("Control: a trusted endpoint still fetches metadata and sends an authorized query")
    void trustedHost_authorizedQuerySent() throws URISyntaxException {
        String trustedHost = "trusted" + UUID.randomUUID().toString().replace("-", "") + ".kusto.windows.net";
        RecordingHttpClient server = new RecordingHttpClient();

        runQuery("https://" + trustedHost, server);

        Assertions.assertTrue(server.requests.stream()
                .anyMatch(r -> r.method == HttpMethod.POST && r.url.contains(trustedHost) && ("Bearer " + SYNTHETIC_TOKEN).equals(r.authorization)),
                "expected an authorized query to the trusted host, got: " + server.requests.size() + " request(s)");
    }

    @Test
    @DisplayName("Untrusted host with a trusted suffix in the path receives no authorized request")
    void untrustedUnparsableHost_noAuthorizedRequestSent() throws URISyntaxException {
        // '_' makes java.net.URI#getHost() return null
        String untrustedHost = "unknown_" + UUID.randomUUID().toString().replace("-", "") + ".example.com";
        String clusterUrl = "https://" + untrustedHost + "/a.kusto.windows.net";
        Assertions.assertNull(new URI(clusterUrl).getHost(), "precondition: host must be unparsable");
        RecordingHttpClient server = new RecordingHttpClient();

        Exception ex = runQuery(clusterUrl, server);

        Assertions.assertTrue(hasCause(ex, KustoClientInvalidConnectionStringException.class),
                "query should fail with KustoClientInvalidConnectionStringException, got: " + ex);
        assertNoTokenSentTo(untrustedHost, server);
        Assertions.assertTrue(server.requests.stream().noneMatch(r -> r.method == HttpMethod.POST),
                "untrusted host must not receive a query request");
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://user@mycluster.kusto.windows.net", "https://user@a_b.kusto.windows.net"})
    @DisplayName("User info is rejected before cluster URL normalization")
    void userInfoBeforeTrustedHost_noRequestsSent(String clusterUrl) {
        RecordingHttpClient server = new RecordingHttpClient();
        ConnectionStringBuilder csb = ConnectionStringBuilder.createWithTokenCredential(clusterUrl,
                ctx -> Mono.just(new AccessToken(SYNTHETIC_TOKEN, OffsetDateTime.now().plusHours(1))));

        Assertions.assertThrows(KustoClientInvalidConnectionStringException.class, () -> new ClientImpl(csb, server));
        Assertions.assertTrue(server.requests.isEmpty(), "no request may be sent, got: " + server.requests.size());
    }

    @Test
    @DisplayName("Untrusted host is rejected before any request, including the unauthenticated metadata request")
    void untrustedParsableHost_noRequestsSent() throws URISyntaxException {
        RecordingHttpClient server = new RecordingHttpClient();

        Exception ex = runQuery("https://unknown-" + UUID.randomUUID() + ".example.com", server);

        Assertions.assertTrue(hasCause(ex, KustoClientInvalidConnectionStringException.class),
                "query should fail with KustoClientInvalidConnectionStringException, got: " + ex);
        Assertions.assertTrue(server.requests.isEmpty(), "no request may be sent, got: " + describe(server));
    }

    @Test
    @DisplayName("Control: an untrusted host is still queried when trusted-endpoint validation is disabled")
    void untrustedParsableHost_validationDisabled_querySent() throws URISyntaxException {
        KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation = false;
        String untrustedHost = "unknown-" + UUID.randomUUID() + ".example.com";
        RecordingHttpClient server = new RecordingHttpClient();

        runQuery("https://" + untrustedHost, server);

        Assertions.assertTrue(server.requests.stream().anyMatch(r -> r.method == HttpMethod.POST && r.url.contains(untrustedHost)),
                "expected the query to be sent, got: " + describe(server));
    }

    @Test
    @DisplayName("Control: a sovereign-cloud endpoint passes the pre-metadata check and receives an authorized query")
    void sovereignCloudHost_authorizedQuerySent() throws URISyntaxException {
        String host = "trusted" + UUID.randomUUID().toString().replace("-", "") + ".kusto.usgovcloudapi.net";
        RecordingHttpClient server = new RecordingHttpClient("https://login.microsoftonline.us", "https://kusto.kusto.usgovcloudapi.net");

        runQuery("https://" + host, server);

        Assertions.assertTrue(server.requests.stream()
                .anyMatch(r -> r.method == HttpMethod.POST && r.url.contains(host) && ("Bearer " + SYNTHETIC_TOKEN).equals(r.authorization)),
                "expected an authorized query to the sovereign host, got: " + describe(server));
    }

    @ParameterizedTest
    @ValueSource(strings = {"query", "streamingQuery", "streamingIngest"})
    @DisplayName("An authenticated client never sends a request, or acquires a token, for a non-loopback http:// endpoint")
    void httpTrustedHost_noTokenInCleartext(String operation) throws URISyntaxException {
        String clusterUrl = "http://trusted" + UUID.randomUUID().toString().replace("-", "") + ".kusto.windows.net";
        RecordingHttpClient server = new RecordingHttpClient();
        List<String> tokenScopes = new CopyOnWriteArrayList<>();

        Exception ex = runOperation(operation, clusterUrl, server, tokenScopes);

        Assertions.assertTrue(hasCause(ex, KustoClientInvalidConnectionStringException.class),
                "operation should fail with KustoClientInvalidConnectionStringException, got: " + ex);
        Assertions.assertTrue(tokenScopes.isEmpty(), "no token may be requested, got scopes: " + tokenScopes);
        Assertions.assertTrue(server.requests.isEmpty(), "no request may be sent, got: " + describe(server));
    }

    @Test
    @DisplayName("Control: an unauthenticated client can still use a plain-http endpoint such as a local emulator")
    void httpUnauthenticatedClient_querySent() throws URISyntaxException {
        KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation = false;
        RecordingHttpClient server = new RecordingHttpClient();
        ClientImpl client = new ClientImpl(new ConnectionStringBuilder("http://kusto_emulator:8080"), server);

        Assertions.assertThrows(Exception.class, () -> client.executeQuery("db", "print 1"));

        Assertions.assertTrue(server.requests.stream()
                .anyMatch(r -> r.method == HttpMethod.POST && r.url.startsWith("http://kusto_emulator:8080/") && r.authorization == null),
                "expected an unauthenticated query to the emulator, got: " + describe(server));
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://management.azure.com", "https://unknown.example.com", "not a uri"})
    @DisplayName("Metadata naming an untrusted KustoServiceResourceId is rejected before a token is requested")
    void untrustedResourceIdInMetadata_noTokenRequested(String resourceId) throws URISyntaxException {
        String host = "trusted" + UUID.randomUUID().toString().replace("-", "") + ".kusto.windows.net";
        RecordingHttpClient server = new RecordingHttpClient("https://login.microsoftonline.com", resourceId);
        List<String> tokenScopes = new CopyOnWriteArrayList<>();

        Exception ex = runOperation("query", "https://" + host, server, tokenScopes);

        Assertions.assertTrue(hasCause(ex, KustoClientInvalidConnectionStringException.class),
                "query should fail with KustoClientInvalidConnectionStringException, got: " + ex);
        Assertions.assertTrue(tokenScopes.isEmpty(), "no token may be requested, got scopes: " + tokenScopes);
        Assertions.assertTrue(server.requests.stream().noneMatch(r -> r.method == HttpMethod.POST),
                "no query may be sent, got: " + describe(server));
    }

    @Test
    @DisplayName("Control: with MFA required, the token is requested for the trusted .kustomfa. resource")
    void mfaRequired_trustedMfaResource_authorizedQuerySent() throws URISyntaxException {
        String host = "trusted" + UUID.randomUUID().toString().replace("-", "") + ".kusto.windows.net";
        RecordingHttpClient server = new RecordingHttpClient();
        server.loginMfaRequired = true;
        List<String> tokenScopes = new CopyOnWriteArrayList<>();

        runOperation("query", "https://" + host, server, tokenScopes);

        Assertions.assertEquals(Collections.singletonList("https://kusto.kustomfa.windows.net/.default"), tokenScopes);
        Assertions.assertTrue(server.requests.stream().anyMatch(r -> r.method == HttpMethod.POST && r.authorization != null),
                "expected an authorized query, got: " + describe(server));
    }

    @Test
    @DisplayName("The resource ID is checked after the MFA rewrite, so an exact trust rule for the raw resource is not enough")
    void mfaRequired_rewrittenResourceNotTrusted_noTokenRequested() throws URISyntaxException {
        String host = "cluster" + UUID.randomUUID().toString().replace("-", "") + ".contoso.com";
        RecordingHttpClient server = new RecordingHttpClient("https://login.microsoftonline.com", "https://api.kusto.contoso.com");
        server.loginMfaRequired = true;
        List<String> tokenScopes = new CopyOnWriteArrayList<>();
        KustoTrustedEndpoints.setOverridePolicy(h -> h.equals(host) || h.equals("api.kusto.contoso.com"));
        try {
            Exception ex = runOperation("query", "https://" + host, server, tokenScopes);

            Assertions.assertTrue(hasCause(ex, KustoClientInvalidConnectionStringException.class),
                    "query should fail with KustoClientInvalidConnectionStringException, got: " + ex);
            Assertions.assertTrue(tokenScopes.isEmpty(), "no token may be requested, got scopes: " + tokenScopes);
        } finally {
            KustoTrustedEndpoints.setOverridePolicy(null);
        }
    }

    @Test
    @DisplayName("Control: a fixed access token does not depend on the metadata resource ID, so it is not checked")
    void fixedAccessToken_untrustedResourceId_querySent() throws URISyntaxException {
        String host = "trusted" + UUID.randomUUID().toString().replace("-", "") + ".kusto.windows.net";
        RecordingHttpClient server = new RecordingHttpClient("https://login.microsoftonline.com", "https://management.azure.com");
        ClientImpl client = new ClientImpl(ConnectionStringBuilder.createWithAadAccessTokenAuthentication("https://" + host, SYNTHETIC_TOKEN), server);

        Assertions.assertThrows(Exception.class, () -> client.executeQuery("db", "print 1"));

        Assertions.assertTrue(server.requests.stream()
                .anyMatch(r -> r.method == HttpMethod.POST && r.url.contains(host) && ("Bearer " + SYNTHETIC_TOKEN).equals(r.authorization)),
                "expected an authorized query to the trusted host, got: " + describe(server));
    }

    @Test
    @DisplayName("Empty cluster metadata fails closed instead of skipping the metadata checks")
    void emptyMetadata_noTokenRequested() throws URISyntaxException {
        String clusterUrl = "https://trusted" + UUID.randomUUID().toString().replace("-", "") + ".kusto.windows.net";
        CloudInfo.manuallyAddToCache(clusterUrl, Mono.empty());
        RecordingHttpClient server = new RecordingHttpClient();
        List<String> tokenScopes = new CopyOnWriteArrayList<>();

        Exception ex = runOperation("query", clusterUrl, server, tokenScopes);

        Assertions.assertNotNull(ex, "query should fail");
        Assertions.assertTrue(tokenScopes.isEmpty(), "no token may be requested, got scopes: " + tokenScopes);
        Assertions.assertTrue(server.requests.isEmpty(), "no request may be sent, got: " + describe(server));
    }

    @Test
    @DisplayName("A streaming query redirect never forwards the token to an untrusted host")
    void streamingQueryRedirectToUntrustedHost_noTokenForwarded() throws URISyntaxException {
        String untrustedHost = "unknown-" + UUID.randomUUID() + ".example.com";
        RecordingHttpClient server = new RecordingHttpClient();
        server.redirectQueriesTo = "https://" + untrustedHost;

        Exception ex = runStreamingQueryWithRedirects("https://trusted" + UUID.randomUUID().toString().replace("-", "") + ".kusto.windows.net", server);

        Assertions.assertTrue(ex instanceof KustoClientInvalidConnectionStringException,
                "query should fail with KustoClientInvalidConnectionStringException, got: " + ex);
        Assertions.assertTrue(server.requests.stream().noneMatch(r -> r.url.contains(untrustedHost)),
                "no request may reach the untrusted host, got: " + describe(server));
    }

    @Test
    @DisplayName("A streaming query redirect never downgrades a request carrying a token from https:// to http://, even to loopback")
    void streamingQueryRedirectHttpsToHttpLoopback_noTokenForwarded() throws URISyntaxException {
        RecordingHttpClient server = new RecordingHttpClient();
        server.redirectQueriesTo = "http://127.0.0.1:8123";

        Exception ex = runStreamingQueryWithRedirects("https://trusted" + UUID.randomUUID().toString().replace("-", "") + ".kusto.windows.net", server);

        Assertions.assertTrue(ex instanceof KustoClientInvalidConnectionStringException,
                "query should fail with KustoClientInvalidConnectionStringException, got: " + ex);
        Assertions.assertTrue(server.requests.stream().noneMatch(r -> r.url.startsWith("http://127.0.0.1")),
                "no request may reach the loopback listener, got: " + describe(server));
    }

    @Test
    @DisplayName("A remote host whose name starts with 'localhost' keeps its credentials, so plain http:// is rejected")
    void httpLocalhostPrefixedRemoteHost_credentialsKept_rejected() throws URISyntaxException {
        KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation = false;
        RecordingHttpClient server = new RecordingHttpClient();
        List<String> tokenScopes = new CopyOnWriteArrayList<>();

        Exception ex = runOperation("query", "http://localhost.example.com:8080", server, tokenScopes);

        Assertions.assertTrue(hasCause(ex, KustoClientInvalidConnectionStringException.class),
                "query should fail with KustoClientInvalidConnectionStringException, got: " + ex);
        Assertions.assertTrue(tokenScopes.isEmpty(), "no token may be requested, got scopes: " + tokenScopes);
        Assertions.assertTrue(server.requests.isEmpty(), "no request may be sent, got: " + describe(server));
    }

    @Test
    @DisplayName("Control: http://localhost still runs without credentials")
    void httpLocalhost_unauthenticatedQuerySent() throws URISyntaxException {
        RecordingHttpClient server = new RecordingHttpClient();
        List<String> tokenScopes = new CopyOnWriteArrayList<>();

        runOperation("query", "http://localhost:8080", server, tokenScopes);

        Assertions.assertTrue(tokenScopes.isEmpty(), "no token may be requested, got scopes: " + tokenScopes);
        Assertions.assertTrue(server.requests.stream()
                .anyMatch(r -> r.method == HttpMethod.POST && r.url.startsWith("http://localhost:8080/") && r.authorization == null),
                "expected an unauthenticated query to localhost, got: " + describe(server));
    }

    @Test
    @DisplayName("Control: a streaming query redirect to another trusted host keeps the token")
    void streamingQueryRedirectToTrustedHost_tokenForwarded() throws URISyntaxException {
        String otherTrustedHost = "other" + UUID.randomUUID().toString().replace("-", "") + ".kusto.windows.net";
        RecordingHttpClient server = new RecordingHttpClient();
        server.redirectQueriesTo = "https://" + otherTrustedHost;

        runStreamingQueryWithRedirects("https://trusted" + UUID.randomUUID().toString().replace("-", "") + ".kusto.windows.net", server);

        Assertions.assertTrue(server.requests.stream()
                .anyMatch(r -> r.url.contains(otherTrustedHost) && ("Bearer " + SYNTHETIC_TOKEN).equals(r.authorization)),
                "expected the redirected query to keep its token, got: " + describe(server));
    }

    private static Exception runStreamingQueryWithRedirects(String clusterUrl, HttpClient server) throws URISyntaxException {
        TokenCredential credential = ctx -> Mono.just(new AccessToken(SYNTHETIC_TOKEN, OffsetDateTime.now().plusHours(1)));
        ClientImpl client = new ClientImpl(ConnectionStringBuilder.createWithTokenCredential(clusterUrl, credential), server);
        ClientRequestProperties properties = new ClientRequestProperties();
        properties.setOption(ClientRequestProperties.OPTION_CLIENT_MAX_REDIRECT_COUNT, 1);
        try {
            client.executeStreamingQuery("db", "print 1", properties);
            return null;
        } catch (Exception e) {
            return e;
        }
    }

    private static Exception runOperation(String operation, String clusterUrl, HttpClient server, List<String> tokenScopes) throws URISyntaxException {
        TokenCredential credential = ctx -> {
            tokenScopes.addAll(ctx.getScopes());
            return Mono.just(new AccessToken(SYNTHETIC_TOKEN, OffsetDateTime.now().plusHours(1)));
        };
        ClientImpl client = new ClientImpl(ConnectionStringBuilder.createWithTokenCredential(clusterUrl, credential), server);
        try {
            switch (operation) {
                case "query":
                    client.executeQuery("db", "print 1");
                    break;
                case "streamingQuery":
                    client.executeStreamingQuery("db", "print 1");
                    break;
                case "streamingIngest":
                    client.executeStreamingIngest("db", "table", new ByteArrayInputStream("a,b".getBytes(StandardCharsets.UTF_8)),
                            null, "csv", null, false);
                    break;
                default:
                    throw new IllegalArgumentException(operation);
            }
            return null;
        } catch (Exception e) {
            return e;
        }
    }

    private static String describe(RecordingHttpClient server) {
        return server.requests.stream().map(r -> r.method + " " + r.url + " auth=" + r.authorization).collect(Collectors.toList()).toString();
    }

    private static boolean hasCause(Throwable t, Class<? extends Throwable> type) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (type.isInstance(c)) {
                return true;
            }
        }
        return false;
    }

    private static Exception runQuery(String clusterUrl, HttpClient server) throws URISyntaxException {
        TokenCredential credential = ctx -> Mono.just(new AccessToken(SYNTHETIC_TOKEN, OffsetDateTime.now().plusHours(1)));
        ConnectionStringBuilder csb = ConnectionStringBuilder.createWithTokenCredential(clusterUrl, credential);
        ClientImpl client = new ClientImpl(csb, server);
        try {
            client.executeQuery("db", "print 1");
            return null;
        } catch (Exception e) {
            return e;
        }
    }

    private static void assertNoTokenSentTo(String host, RecordingHttpClient server) {
        List<String> authorized = server.requests.stream()
                .filter(r -> r.url.toLowerCase().contains(host.toLowerCase()) && r.authorization != null)
                .map(r -> r.method + " " + r.url + " [Authorization: " + r.authorization + "]")
                .collect(Collectors.toList());
        Assertions.assertTrue(authorized.isEmpty(), "Authorized request sent to untrusted host " + host + ": " + authorized);
    }

    private static final class RecordedRequest {
        final HttpMethod method;
        final String url;
        final String authorization;

        RecordedRequest(HttpRequest request) {
            this.method = request.getHttpMethod();
            this.url = request.getUrl().toString();
            this.authorization = request.getHeaders().getValue(HttpHeaderName.AUTHORIZATION);
        }
    }

    /** Fake server: serves plausible (or deliberately tampered) cluster metadata and records everything it receives. */
    private static final class RecordingHttpClient implements HttpClient {
        final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
        private final String loginEndpoint;
        private final String kustoServiceResourceId;
        boolean loginMfaRequired;
        String redirectQueriesTo;

        RecordingHttpClient() {
            this("https://login.microsoftonline.com", "https://kusto.kusto.windows.net");
        }

        RecordingHttpClient(String loginEndpoint, String kustoServiceResourceId) {
            this.loginEndpoint = loginEndpoint;
            this.kustoServiceResourceId = kustoServiceResourceId;
        }

        @Override
        public Mono<HttpResponse> send(HttpRequest request) {
            requests.add(new RecordedRequest(request));
            if (request.getHttpMethod() == HttpMethod.GET && request.getUrl().getPath().endsWith("/v1/rest/auth/metadata")) {
                return Mono.just(new FakeResponse(request, 200, "{\"AzureAD\":{"
                        + "\"LoginEndpoint\":\"" + loginEndpoint + "\","
                        + "\"LoginMfaRequired\":" + loginMfaRequired + ","
                        + "\"KustoClientAppId\":\"db662dc1-0cfe-4e1c-a843-19a68e65be58\","
                        + "\"KustoClientRedirectUri\":\"https://microsoft/kustoclient\","
                        + "\"KustoServiceResourceId\":\"" + kustoServiceResourceId + "\","
                        + "\"FirstPartyAuthorityUrl\":\"https://login.microsoftonline.com/f8cdef31-a31e-4b4a-93e4-5f571e91255a\"}}"));
            }
            if (redirectQueriesTo != null && !request.getUrl().toString().startsWith(redirectQueriesTo)) {
                FakeResponse redirect = new FakeResponse(request, 302, "{\"error\":{\"code\":\"Redirect\",\"message\":\"moved\"}}");
                redirect.headers.set(HttpHeaderName.LOCATION, redirectQueriesTo + request.getUrl().getPath());
                return Mono.just(redirect);
            }
            return Mono.just(new FakeResponse(request, 401, "{\"error\":{\"code\":\"Unauthorized\",\"message\":\"captured\"}}"));
        }
    }

    private static final class FakeResponse extends HttpResponse {
        private final int status;
        private final byte[] body;
        private final HttpHeaders headers = new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "application/json");

        FakeResponse(HttpRequest request, int status, String body) {
            super(request);
            this.status = status;
            this.body = body.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public int getStatusCode() {
            return status;
        }

        @Override
        @Deprecated
        public String getHeaderValue(String name) {
            return headers.getValue(HttpHeaderName.fromString(name));
        }

        @Override
        public HttpHeaders getHeaders() {
            return headers;
        }

        @Override
        public Flux<ByteBuffer> getBody() {
            return Flux.just(ByteBuffer.wrap(body));
        }

        @Override
        public Mono<byte[]> getBodyAsByteArray() {
            return Mono.just(body);
        }

        @Override
        public Mono<String> getBodyAsString() {
            return Mono.just(new String(body, StandardCharsets.UTF_8));
        }

        @Override
        public Mono<String> getBodyAsString(Charset charset) {
            return Mono.just(new String(body, charset));
        }
    }
}
