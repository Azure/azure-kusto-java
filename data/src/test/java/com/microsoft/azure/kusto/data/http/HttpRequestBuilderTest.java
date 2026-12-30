package com.microsoft.azure.kusto.data.http;

import com.microsoft.azure.kusto.data.exceptions.DataClientException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class HttpRequestBuilderTest {

    @ParameterizedTest
    @ValueSource(strings = {"http://mycluster.kusto.windows.net/v2/rest/query", "http://kusto_emulator:8080/v2/rest/query",
            "http://127.1.2.3.4/v2/rest/query", "http://127.0.0.999/v2/rest/query", "http://127.0.0/v2/rest/query"})
    @DisplayName("A bearer token is never sent to a remote host over http://")
    void remoteHttpWithAuthorization_throws(String url) {
        HttpRequestBuilder builder = HttpRequestBuilder.newPost(url).withAuthorization("Bearer synthetic-token");

        Assertions.assertThrows(DataClientException.class, builder::build);
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://localhost:8080/v2/rest/query", "http://LocalHost:8080/v2/rest/query", "http://127.0.0.1:8080/v2/rest/query",
            "http://127.10.20.30/v2/rest/query"})
    @DisplayName("Loopback hosts may receive a bearer token over http://")
    void loopbackHttpWithAuthorization_allowed(String url) {
        HttpRequestBuilder builder = HttpRequestBuilder.newPost(url).withAuthorization("Bearer synthetic-token");

        Assertions.assertDoesNotThrow(builder::build);
    }
}
