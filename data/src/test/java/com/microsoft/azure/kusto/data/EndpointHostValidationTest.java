package com.microsoft.azure.kusto.data;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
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

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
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

    /** Fake server: serves plausible cluster metadata and records everything it receives. */
    private static final class RecordingHttpClient implements HttpClient {
        final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();

        @Override
        public Mono<HttpResponse> send(HttpRequest request) {
            requests.add(new RecordedRequest(request));
            if (request.getHttpMethod() == HttpMethod.GET && request.getUrl().getPath().endsWith("/v1/rest/auth/metadata")) {
                return Mono.just(new FakeResponse(request, 200, "{\"AzureAD\":{"
                        + "\"LoginEndpoint\":\"https://login.microsoftonline.com\","
                        + "\"LoginMfaRequired\":false,"
                        + "\"KustoClientAppId\":\"db662dc1-0cfe-4e1c-a843-19a68e65be58\","
                        + "\"KustoClientRedirectUri\":\"https://microsoft/kustoclient\","
                        + "\"KustoServiceResourceId\":\"https://kusto.kusto.windows.net\","
                        + "\"FirstPartyAuthorityUrl\":\"https://login.microsoftonline.com/f8cdef31-a31e-4b4a-93e4-5f571e91255a\"}}"));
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
