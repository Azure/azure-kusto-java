package com.microsoft.azure.kusto.data.auth.endpoints;

import java.lang.invoke.MethodHandles;
import java.net.URI;
import java.net.MalformedURLException;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.microsoft.azure.kusto.data.Ensure;
import com.microsoft.azure.kusto.data.UriUtils;
import com.microsoft.azure.kusto.data.auth.CloudInfo;
import com.microsoft.azure.kusto.data.exceptions.KustoClientInvalidConnectionStringException;

/**
 * A helper class to determine which DNS names are "well-known/trusted"'
 * Kusto endpoints. Untrusted endpoints might require additional configuration
 * before they can be used, for security reasons.
 */
public class KustoTrustedEndpoints {
    private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    public static boolean enableWellKnownKustoEndpointsValidation = true;
    private static final Pattern BARE_HOST = Pattern.compile("([A-Za-z0-9_-]+(?:\\.[A-Za-z0-9_-]+)*)(?::[0-9]{1,5})?");
    private static final Map<String, FastSuffixMatcher> matchers;
    private static FastSuffixMatcher additionalMatcher;
    private static Predicate<String> overrideMatcher; // We could unify this with matchers, but separating makes debugging easier

    static {
        matchers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

        WellKnownKustoEndpointsData.getInstance().AllowedEndpointsByLogin.forEach((key, value) -> {
            List<MatchRule> rules = new ArrayList<>();
            value.AllowedKustoSuffixes.forEach(suffix -> rules.add(new MatchRule(suffix, false)));
            value.AllowedKustoHostnames.forEach(hostname -> rules.add(new MatchRule(hostname, true)));
            matchers.put(key, FastSuffixMatcher.create(rules));
        });

        additionalMatcher = null;
        overrideMatcher = null;
    }

    /**
     * @param matcher Rules that determine if a hostname is a valid/trusted Kusto endpoint
     *                (replaces existing rules). NuisLocalAddressolicy".
     */
    public static void setOverridePolicy(Predicate<String> matcher) {
        overrideMatcher = matcher;
    }

    /**
     * Throw an exception if the endpoint specified is not trusted.
     *
     * @param uri           - Kusto endpoint
     * @param loginEndpoint The login endpoint to check against.
     * @throws KustoClientInvalidConnectionStringException - Endpoint is not a trusted Kusto endpoint
     */
    public static void validateTrustedEndpoint(String uri, String loginEndpoint) throws KustoClientInvalidConnectionStringException {
        Ensure.argIsNotNull(uri, "uri");
        String bareHost = getBareHost(uri);
        if (bareHost != null) {
            validateHostnameIsTrusted(bareHost, loginEndpoint);
            return;
        }
        try {
            validateTrustedEndpoint(new URI(uri), loginEndpoint);
        } catch (URISyntaxException ex) {
            throw new KustoClientInvalidConnectionStringException(uri, ex.getMessage(), ex);
        }
    }

    /**
     * Throw an exception if the endpoint specified is not trusted.
     *
     * @param uri - Kusto endpoint
     * @throws KustoClientInvalidConnectionStringException - Endpoint is not a trusted Kusto endpoint
     */
    public static void validateTrustedEndpoint(String uri) throws KustoClientInvalidConnectionStringException {
        try {
            // TODO: if this method will be used, replace the sync retrieveCloudInfoForCluster with the async one
            String host = getTrustHost(new URI(uri));
            validateHostnameIsTrustedInAnyCloud(host);
            validateHostnameIsTrusted(host, CloudInfo.retrieveCloudInfoForCluster(uri).getLoginEndpoint());
        } catch (URISyntaxException ex) {
            throw new KustoClientInvalidConnectionStringException(ex);
        }
    }

    /**
     * Throw an exception if the endpoint is not trusted for any known cloud. Use this before requesting cluster metadata,
     * when the login endpoint (and so the cloud) is not yet known. Once the metadata is known, also call
     * {@link #validateTrustedEndpoint(String, String)}.
     * When {@link #enableWellKnownKustoEndpointsValidation} is false this check does nothing; the cloud-specific check logs the warning.
     *
     * @param uri Kusto endpoint URI
     * @throws KustoClientInvalidConnectionStringException - Endpoint is not trusted for any known cloud
     */
    public static void validateTrustedEndpointForAnyCloud(String uri) throws KustoClientInvalidConnectionStringException {
        Ensure.argIsNotNull(uri, "uri");
        String bareHost = getBareHost(uri);
        if (bareHost != null) {
            validateHostnameIsTrustedInAnyCloud(bareHost);
            return;
        }
        try {
            validateHostnameIsTrustedInAnyCloud(getTrustHost(new URI(uri)));
        } catch (URISyntaxException ex) {
            throw new KustoClientInvalidConnectionStringException(uri, ex.getMessage(), ex);
        }
    }

    /**
     * Throw an exception if the Kusto service resource ID returned in cluster metadata (which determines the token scope)
     * is not trusted. It is trusted if its host is a well-known Kusto host for the login endpoint, is the cluster host, is
     * explicitly trusted through {@link #setOverridePolicy} or {@link #addTrustedHosts}, or is a loopback address.
     * A blank resource ID is ignored. When {@link #enableWellKnownKustoEndpointsValidation} is false, a warning is logged instead.
     *
     * @param resourceId    The KustoServiceResourceId from the cluster metadata
     * @param clusterUrl    The cluster the metadata was retrieved from
     * @param loginEndpoint The login endpoint from the same metadata
     * @throws KustoClientInvalidConnectionStringException - The resource ID is not trusted
     */
    public static void validateKustoServiceResourceId(String resourceId, String clusterUrl, String loginEndpoint)
            throws KustoClientInvalidConnectionStringException {
        if (resourceId == null || resourceId.trim().isEmpty()) {
            return;
        }

        String host = null;
        try {
            host = requireHost(new URI(resourceId));
        } catch (URISyntaxException | KustoClientInvalidConnectionStringException ignored) {
            // Reported below as untrusted
        }

        if (host != null && isTrustedResourceHost(host, clusterUrl, loginEndpoint)) {
            return;
        }

        if (!enableWellKnownKustoEndpointsValidation) {
            log.warn("Cluster '{}' returned an untrusted KustoServiceResourceId '{}'; please see https://aka.ms/kustotrustedendpoints.", clusterUrl,
                    resourceId);
            return;
        }

        throw new KustoClientInvalidConnectionStringException(
                String.format(
                        "$$ALERT[ValidateKustoServiceResourceId]: Cluster '%s' returned an untrusted KustoServiceResourceId '%s'; please see https://aka.ms/kustotrustedendpoints",
                        clusterUrl, resourceId));
    }

    private static boolean isTrustedResourceHost(String host, String clusterUrl, String loginEndpoint) {
        if (UriUtils.isLocalAddress(host)) {
            return true;
        }

        FastSuffixMatcher wellKnown = matchers.get(loginEndpoint);
        if (wellKnown != null && wellKnown.isMatch(host)) {
            return true;
        }

        Predicate<String> override = overrideMatcher;
        if (override != null && override.test(host)) {
            return true;
        }

        FastSuffixMatcher additional = additionalMatcher;
        if (additional != null && additional.isMatch(host)) {
            return true;
        }

        try {
            return host.equalsIgnoreCase(getTrustHost(new URI(clusterUrl)));
        } catch (URISyntaxException | KustoClientInvalidConnectionStringException ex) {
            return false;
        }
    }

    /**
     * Validate that the endpoint has an unambiguous host before sending a request.
     *
     * @param uri Kusto endpoint URI
     * @throws KustoClientInvalidConnectionStringException - Endpoint has no valid host
     */
    public static void validateEndpointHost(String uri) throws KustoClientInvalidConnectionStringException {
        try {
            requireHost(new URI(uri));
        } catch (URISyntaxException ex) {
            throw new KustoClientInvalidConnectionStringException(uri, ex.getMessage(), ex);
        }
    }

    /**
     * Is the endpoint uri trusted?
     *
     * @param uri           The endpoint to inspect.
     * @param loginEndpoint The login endpoint to check against.
     * @throws KustoClientInvalidConnectionStringException - Endpoint is not a trusted Kusto endpoint
     */
    public static void validateTrustedEndpoint(URI uri, String loginEndpoint) throws KustoClientInvalidConnectionStringException {
        validateHostnameIsTrusted(getTrustHost(uri), loginEndpoint);
    }

    private static String getTrustHost(URI uri) {
        Ensure.argIsNotNull(uri, "uri");
        String bareHost = getBareHost(uri.toString());
        return bareHost != null ? bareHost : requireHost(uri);
    }

    // Public trust checks historically accepted a bare "host" or "host:port" without a scheme.
    private static String getBareHost(String value) {
        Matcher matcher = BARE_HOST.matcher(value);
        if (!matcher.matches()) {
            return null;
        }
        String host = matcher.group(1);
        if (isMalformedNumericAddress(host)) {
            throw new KustoClientInvalidConnectionStringException("Kusto endpoint URI must contain a valid, unambiguous hostname.");
        }
        return host;
    }

    private static String requireHost(URI uri) {
        Ensure.argIsNotNull(uri, "uri");
        // HTTP clients disagree on authorities with user info, so the validated host might not be the one contacted.
        String rawAuthority = uri.getRawAuthority();
        if (!uri.isAbsolute() || (rawAuthority != null && rawAuthority.contains("@"))) {
            throw new KustoClientInvalidConnectionStringException("Kusto endpoint URI must contain a valid, unambiguous hostname.");
        }
        String uriHost = uri.getHost();
        String requestHost;
        try {
            // Match java.net.URL, which Azure Core uses to interpret the request authority.
            requestHost = uri.toURL().getHost();
        } catch (MalformedURLException ex) {
            throw new KustoClientInvalidConnectionStringException(uri.toString(), "Kusto endpoint URI must contain a valid hostname.", ex);
        }

        if (uriHost == null) {
            String authorityHost = getUnderscoreHost(uri);
            if (authorityHost == null || !authorityHost.equalsIgnoreCase(requestHost)) {
                throw new KustoClientInvalidConnectionStringException("Kusto endpoint URI must contain a valid, unambiguous hostname.");
            }
            requestHost = authorityHost;
        } else if (requestHost == null || !uriHost.equalsIgnoreCase(requestHost)) {
            throw new KustoClientInvalidConnectionStringException("Kusto endpoint URI must contain a valid, unambiguous hostname.");
        }

        if (requestHost == null || requestHost.isEmpty() || isMalformedNumericAddress(requestHost)) {
            throw new KustoClientInvalidConnectionStringException("Kusto endpoint URI must contain a valid, unambiguous hostname.");
        }
        return requestHost;
    }

    private static String getUnderscoreHost(URI uri) {
        String authority = uri.getRawAuthority();
        if (authority == null) {
            return null;
        }

        int userInfoEnd = authority.lastIndexOf('@');
        String hostPort = userInfoEnd >= 0 ? authority.substring(userInfoEnd + 1) : authority;
        int colon = hostPort.lastIndexOf(':');
        if (colon >= 0) {
            if (colon != hostPort.indexOf(':') || !hostPort.substring(colon + 1).matches("[0-9]+")) {
                return null;
            }
            hostPort = hostPort.substring(0, colon);
        }

        if (!hostPort.contains("_") || !hostPort.matches("[A-Za-z0-9_.-]+")) {
            return null;
        }

        for (String label : hostPort.split("\\.", -1)) {
            if (label.isEmpty() || label.length() > 63 || label.startsWith("-") || label.endsWith("-")) {
                return null;
            }
        }
        return hostPort;
    }

    private static boolean isMalformedNumericAddress(String host) {
        if (!host.matches("[0-9.]+")) {
            return false;
        }

        String[] octets = host.split("\\.", -1);
        if (octets.length != 4) {
            return true;
        }
        for (String octet : octets) {
            try {
                if (octet.isEmpty() || Integer.parseInt(octet) > 255) {
                    return true;
                }
            } catch (NumberFormatException ex) {
                return true;
            }
        }
        return false;
    }

    /**
     * Adds the rules that determine if a hostname is a valid/trusted Kusto endpoint
     * (extends existing rules).
     *
     * @param rules   - A set of rules
     * @param replace - If true nullifies the last added rules
     */
    public static void addTrustedHosts(List<MatchRule> rules, boolean replace) {
        if (rules == null || rules.isEmpty()) {
            if (replace) {
                additionalMatcher = null;
            }
            return;
        }

        additionalMatcher = FastSuffixMatcher.create(replace ? null : additionalMatcher, rules);
    }

    private static void validateHostnameIsTrusted(String hostname, String loginEndpoint) {
        if (isHostnameTrusted(hostname, wellKnown -> {
            FastSuffixMatcher matcher = matchers.get(loginEndpoint);
            return matcher != null && matcher.isMatch(wellKnown);
        })) {
            return;
        }

        if (!enableWellKnownKustoEndpointsValidation) {
            log.warn("Can't communicate with '{}' as this hostname is currently not trusted; please see https://aka.ms/kustotrustedendpoints.", hostname);
            return;
        }

        throw untrustedHostname(hostname);
    }

    private static void validateHostnameIsTrustedInAnyCloud(String hostname) {
        if (!enableWellKnownKustoEndpointsValidation
                || isHostnameTrusted(hostname, wellKnown -> matchers.values().stream().anyMatch(matcher -> matcher.isMatch(wellKnown)))) {
            return;
        }

        throw untrustedHostname(hostname);
    }

    private static boolean isHostnameTrusted(String hostname, Predicate<String> wellKnownMatcher) {
        // The loopback is unconditionally allowed (since we trust ourselves)
        if (UriUtils.isLocalAddress(hostname)) {
            return true;
        }

        // Either check the override matcher OR the well-known matchers:
        Predicate<String> override = overrideMatcher;
        if (override != null ? override.test(hostname) : wellKnownMatcher.test(hostname)) {
            return true;
        }

        FastSuffixMatcher matcher = additionalMatcher;
        return matcher != null && matcher.isMatch(hostname);
    }

    private static KustoClientInvalidConnectionStringException untrustedHostname(String hostname) {
        return new KustoClientInvalidConnectionStringException(
                String.format(
                        "$$ALERT[ValidateHostnameIsTrusted]: Can't communicate with '%s' as this hostname is currently not trusted; please see https://aka.ms/kustotrustedendpoints",
                        hostname));
    }
}
