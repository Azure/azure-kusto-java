package com.microsoft.azure.kusto.data;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import org.apache.http.conn.EofSensorInputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeader;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.core.util.Context;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.microsoft.azure.kusto.data.exceptions.DataServiceException;
import com.microsoft.azure.kusto.data.exceptions.DataWebException;
import com.microsoft.azure.kusto.data.exceptions.ExceptionUtils;
import com.microsoft.azure.kusto.data.exceptions.OneApiError;
import com.microsoft.azure.kusto.data.exceptions.ThrottleException;
import com.microsoft.azure.kusto.data.exceptions.WebException;
import com.microsoft.azure.kusto.data.http.CloseParentResourcesStream;
import com.microsoft.azure.kusto.data.http.HttpRequestBuilder;
import com.microsoft.azure.kusto.data.http.HttpStatus;
import com.microsoft.azure.kusto.data.req.RequestUtils;
import com.microsoft.azure.kusto.data.res.ResponseState;

import reactor.core.publisher.Mono;

public abstract class BaseClient implements Client, StreamingClient {

    private static final int EXTRA_TIMEOUT_FOR_CLIENT_SIDE = (int) TimeUnit.SECONDS.toMillis(30);

    // Make logger available to implementations
    protected static final Logger LOGGER = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    protected HttpClient httpClient;

    public BaseClient(HttpClient httpClient) {
        this.httpClient = httpClient;
    }

    protected Mono<String> postAsync(HttpRequest request, long timeoutMs) {
        return httpClient.send(request, getContextTimeout(timeoutMs))
                .flatMap(response -> Utils.getResponseBody(response)
                        .map(responseBody -> {
                            switch (response.getStatusCode()) {
                                case HttpStatus.OK:
                                    return responseBody;
                                case HttpStatus.TOO_MANY_REQS:
                                    throw new ThrottleException(response.getRequest().getUrl().toString());
                                default:
                                    throw createExceptionFromResponse(
                                            response.getRequest().getUrl().toString(), response, null, responseBody);
                            }
                        }).doFinally(ignore -> response.close()))
                .onErrorMap(e -> {
                    if (e instanceof DataServiceException) {
                        return e;
                    }
                    return ExceptionUtils.createExceptionOnPost((Exception) e, request.getUrl(), "async");
                });
    }

    protected Mono<InputStream> postToStreamingOutputAsync(HttpRequest request, long timeoutMs,
            int currentRedirectCounter, int maxRedirectCount) {
        ResponseState state = new ResponseState();
        return httpClient.send(request, getContextTimeout(timeoutMs))
                .flatMap(httpResponse -> {
                    state.setHttpResponse(httpResponse);
                    int responseStatusCode = httpResponse.getStatusCode();
                    if (responseStatusCode == HttpStatus.OK) {
                        state.setReturnInputStream(true);
                        return httpResponse.getBodyAsInputStream() // TODO: since we want to just close on EOF should we implement EofSensorInputStream
                                                                   // ourselves and remove the remaining Apache dependency or not?
                                .map(inputStream -> new EofSensorInputStream(new CloseParentResourcesStream(httpResponse, inputStream), null));
                    }

                    return handleErrorResponse(httpResponse, state, request, timeoutMs, currentRedirectCounter, maxRedirectCount);
                })
                .onErrorMap(IOException.class, e -> new DataServiceException(request.getUrl().toString(),
                        "postToStreamingOutput failed to get or decompress response stream", e, false))
                .onErrorMap(UncheckedIOException.class, e -> ExceptionUtils.createExceptionOnPost(e, request.getUrl(), "streaming async"))
                .onErrorMap(e -> e instanceof Exception && !(e instanceof RedirectRejectedException),
                        e -> createExceptionFromResponse(request.getUrl().toString(), state.getHttpResponse(), (Exception) e,
                                state.getErrorFromResponse()))
                .doFinally(ignored -> closeResourcesIfNeeded(state.isReturnInputStream(), state.getHttpResponse()));
    }

    private Mono<InputStream> handleErrorResponse(HttpResponse httpResponse, ResponseState state, HttpRequest request,
            long timeoutMs, int currentRedirectCounter, int maxRedirectCount) {
        return Utils.getResponseBody(httpResponse)
                .flatMap(content -> {
                    state.setErrorFromResponse(content);
                    Optional<HttpHeader> redirectLocation = shouldPostToOriginalUrlDueToRedirect(
                            httpResponse.getStatusCode(), currentRedirectCounter, maxRedirectCount)
                                    ? Optional.ofNullable(httpResponse.getHeaders().get(HttpHeaderName.LOCATION))
                                            .filter(location -> !location.getValue().equals(request.getUrl().toString()))
                                    : Optional.empty();
                    if (!redirectLocation.isPresent() && (content.isEmpty() || content.equals("{}"))) {
                        throw new DataServiceException(request.getUrl().toString(),
                                "postToStreamingOutputAsync failed to get or decompress response body.",
                                true);
                    }

                    // Ideal to close here (as opposed to finally) so that if any data can't be flushed, the exception will be properly thrown and
                    // handled
                    httpResponse.close();

                    if (redirectLocation.isPresent()) {
                        URI redirectUri = resolveRedirectUri(request.getUrl(), redirectLocation.get().getValue());
                        HttpRequest redirectRequest = HttpRequestBuilder
                                .fromExistingRequest(request)
                                .withURL(redirectUri.toString())
                                .build();
                        return postToStreamingOutputAsync(redirectRequest, timeoutMs, currentRedirectCounter + 1, maxRedirectCount);
                    }

                    throw createExceptionFromResponse(request.getUrl().toString(), httpResponse, null, state.getErrorFromResponse());
                });
    }

    public static DataServiceException createExceptionFromResponse(String url, HttpResponse httpResponse, Exception thrownException, String errorFromResponse) {
        if (httpResponse == null) {
            return new DataServiceException(url, "POST failed to send request", thrownException, false);
        }
        /*
         * TODO: When we add another streaming API that returns a KustoOperationResult, we'll need to handle the 2 types of content errors this API can return:
         * (1) Inline error (engine identifies error after it starts building the json result), or (2) in the KustoOperationResult's QueryCompletionInformation,
         * both of which present with "200 OK". See .Net's DataReaderParser.
         */
        String activityId = determineActivityId(httpResponse);
        String message = errorFromResponse;
        WebException formattedException = new WebException(errorFromResponse, httpResponse, thrownException);
        boolean isPermanent = false;
        if (!StringUtils.isBlank(errorFromResponse)) {
            try {
                JsonNode jsonObject = Utils.getObjectMapper().readTree(errorFromResponse);
                if (jsonObject.has("error")) {
                    formattedException = new DataWebException(errorFromResponse, httpResponse, thrownException);
                    OneApiError apiError = ((DataWebException) formattedException).getApiError();
                    message = apiError.getDescription();
                    isPermanent = apiError.isPermanent();
                } else if (jsonObject.has("message")) {
                    message = jsonObject.get("message").asText();
                }
            } catch (JsonProcessingException e) {
                // It's not ideal to use an exception here for control flow, but we can't know if it's a valid JSON until we try to parse it
                LOGGER.debug("json processing error happened while parsing errorFromResponse {}", e.getMessage(), e);
            }
        } else {
            if (httpResponse.getStatusCode() == HttpStatus.FORBIDDEN || httpResponse.getStatusCode() == HttpStatus.UNAUTHORIZED) {
                isPermanent = true;
            }
            message = String.format("Http StatusCode='%s'", httpResponse.getStatusCode());
        }

        return new DataServiceException(
                url,
                String.format("%s, ActivityId='%s'", message, activityId),
                formattedException,
                isPermanent);
    }

    private static Context getContextTimeout(long timeoutMs) {
        int requestTimeout = timeoutMs > Integer.MAX_VALUE ? Integer.MAX_VALUE : Math.toIntExact(timeoutMs) + EXTRA_TIMEOUT_FOR_CLIENT_SIDE;

        return RequestUtils.contextWithTimeout(Duration.ofMillis(requestTimeout));
    }

    private static void closeResourcesIfNeeded(boolean returnInputStream, HttpResponse httpResponse) {
        // If we close the resources after returning the InputStream to the user, he won't be able to read from it - used in streaming query
        if (!returnInputStream) {
            if (httpResponse != null) {
                httpResponse.close();
            }
        }
    }

    /**
     * Resolves the redirect location against the original request URL. Since the original request (including its
     * Authorization header) is replayed to the redirect target, only same-origin redirects (identical scheme, host
     * and port) are followed; any other redirect is rejected.
     */
    static URI resolveRedirectUri(URL originalUrl, String location) {
        URI originalUri;
        URI redirectUri;
        try {
            originalUri = originalUrl.toURI();
            if (StringUtils.isBlank(location)) {
                throw new RedirectRejectedException(originalUrl.toString(), "Empty redirect location received from the service", null);
            }
            // URI.resolve follows RFC 2396 and drops the last path segment for query-only references; RFC 3986 §5.2.2 keeps it.
            redirectUri = location.startsWith("?")
                    ? new URI(originalUri.getScheme() + "://" + originalUri.getRawAuthority() + originalUri.getRawPath() + location)
                    : originalUri.resolve(location);
        } catch (URISyntaxException | IllegalArgumentException e) {
            throw new RedirectRejectedException(originalUrl.toString(), "Invalid redirect location received from the service", e);
        }

        if (!isSameOrigin(originalUri, redirectUri)) {
            throw new RedirectRejectedException(originalUrl.toString(), "Refusing to follow redirect to a different origin", null);
        }
        return redirectUri;
    }

    private static final class RedirectRejectedException extends DataServiceException {
        RedirectRejectedException(String url, String message, Exception cause) {
            super(url, message, cause, true);
        }
    }

    private static boolean isSameOrigin(URI a, URI b) {
        return a.getScheme() != null && a.getScheme().equalsIgnoreCase(b.getScheme())
                && hostsMatch(a.getHost(), b.getHost())
                && effectivePort(a) == effectivePort(b);
    }

    private static boolean hostsMatch(String first, String second) {
        if (first == null || second == null) {
            return false;
        }
        int zoneStart = first.indexOf('%');
        return zoneStart < 0 ? first.equalsIgnoreCase(second)
                : first.regionMatches(true, 0, second, 0, zoneStart) && first.substring(zoneStart).equals(second.substring(zoneStart));
    }

    private static int effectivePort(URI uri) {
        if (uri.getPort() != -1) {
            return uri.getPort();
        }
        return "https".equalsIgnoreCase(uri.getScheme()) ? 443 : "http".equalsIgnoreCase(uri.getScheme()) ? 80 : -1;
    }

    private static boolean shouldPostToOriginalUrlDueToRedirect(int status, int redirectCount, int maxRedirectCount) {
        return (status == HttpStatus.FOUND || status == HttpStatus.TEMP_REDIRECT) && redirectCount + 1 <= maxRedirectCount;
    }

    private static String determineActivityId(HttpResponse httpResponse) {
        String activityId = "";

        Optional<HttpHeader> activityIdHeader = Optional.ofNullable(
                httpResponse.getHeaders().get(HttpHeaderName.fromString("x-ms-activity-id")));
        if (activityIdHeader.isPresent()) {
            activityId = activityIdHeader.get().getValue();
        }
        return activityId;
    }

}
