package io.github.lukaszsamson.spark.rabbitmq;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConnectorOptionsAuthAndLimitsTest {

    private static Map<String, String> base() {
        Map<String, String> map = new LinkedHashMap<>();
        map.put("endpoints", "localhost:5552");
        map.put("stream", "test-stream");
        return map;
    }

    private static Map<String, String> oauth2() {
        Map<String, String> map = base();
        map.put("oauth2.tokenEndpointUri", "https://idp.example/token");
        map.put("oauth2.clientId", "spark");
        map.put("oauth2.clientSecret", "s3cret");
        return map;
    }

    @Test
    void parsesFrameAndDecompressionLimits() {
        Map<String, String> map = base();
        map.put("requestedMaxFrameSize", "2097152");
        map.put("maxFrameSizeBeforeAuthentication", "16384");
        map.put("maxUncompressedSubEntryBatchSize", "1048576");
        map.put("maxUncompressedSizePerChunk", "8388608");

        ConnectorOptions opts = new ConnectorOptions(map);
        opts.validateCommon();

        assertThat(opts.getRequestedMaxFrameSize()).isEqualTo(2_097_152);
        assertThat(opts.getMaxFrameSizeBeforeAuthentication()).isEqualTo(16_384);
        assertThat(opts.getMaxUncompressedSubEntryBatchSize()).isEqualTo(1_048_576);
        assertThat(opts.getMaxUncompressedSizePerChunk()).isEqualTo(8_388_608);
    }

    @Test
    void limitsDefaultToUnset() {
        ConnectorOptions opts = new ConnectorOptions(base());
        opts.validateCommon();

        assertThat(opts.getRequestedMaxFrameSize()).isNull();
        assertThat(opts.getMaxFrameSizeBeforeAuthentication()).isNull();
        assertThat(opts.getMaxUncompressedSubEntryBatchSize()).isNull();
        assertThat(opts.getMaxUncompressedSizePerChunk()).isNull();
        assertThat(opts.getSaslMechanism()).isNull();
        assertThat(opts.isOAuth2Enabled()).isFalse();
    }

    @Test
    void rejectsNonPositiveLimits() {
        for (String key : new String[] {"requestedMaxFrameSize", "maxFrameSizeBeforeAuthentication",
                "maxUncompressedSubEntryBatchSize", "maxUncompressedSizePerChunk"}) {
            Map<String, String> map = base();
            map.put(key, "0");
            ConnectorOptions opts = new ConnectorOptions(map);
            assertThatThrownBy(opts::validateCommon)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(key);
        }
    }

    @Test
    void rejectsSubEntryLimitAboveChunkLimit() {
        Map<String, String> map = base();
        map.put("maxUncompressedSubEntryBatchSize", "2048");
        map.put("maxUncompressedSizePerChunk", "1024");
        ConnectorOptions opts = new ConnectorOptions(map);

        assertThatThrownBy(opts::validateCommon)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxUncompressedSizePerChunk");
    }

    @Test
    void parsesSaslMechanismCaseInsensitively() {
        Map<String, String> map = base();
        map.put("saslMechanism", "External");
        ConnectorOptions opts = new ConnectorOptions(map);
        opts.validateCommon();

        assertThat(opts.getSaslMechanism()).isEqualTo(ConnectorOptions.SaslMechanism.EXTERNAL);
    }

    @Test
    void rejectsUnknownSaslMechanism() {
        Map<String, String> map = base();
        map.put("saslMechanism", "scram");

        assertThatThrownBy(() -> new ConnectorOptions(map))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("saslMechanism");
    }

    @Test
    void parsesOAuth2Options() {
        Map<String, String> map = oauth2();
        map.put("oauth2.grantType", "client_credentials");
        map.put("oauth2.parameter.scope", "rabbitmq.read:*/*");
        map.put("oauth2.parameter.audience", "rabbitmq");
        map.put("oauth2.tls.truststore", "/etc/ssl/idp.p12");
        map.put("oauth2.tls.truststorePassword", "changeit");
        map.put("oauth2.tls.ciphers", "TLS_AES_256_GCM_SHA384, TLS_AES_128_GCM_SHA256");

        ConnectorOptions opts = new ConnectorOptions(map);
        opts.validateCommon();

        assertThat(opts.isOAuth2Enabled()).isTrue();
        assertThat(opts.getOAuth2TokenEndpointUri()).isEqualTo("https://idp.example/token");
        assertThat(opts.getOAuth2ClientId()).isEqualTo("spark");
        assertThat(opts.getOAuth2ClientSecret()).isEqualTo("s3cret");
        assertThat(opts.getOAuth2GrantType()).isEqualTo("client_credentials");
        assertThat(opts.getOAuth2Parameters())
                .containsExactly(Map.entry("audience", "rabbitmq"),
                        Map.entry("scope", "rabbitmq.read:*/*"));
        assertThat(opts.getOAuth2TlsTruststore()).isEqualTo("/etc/ssl/idp.p12");
        assertThat(opts.getOAuth2TlsCiphers())
                .containsExactly("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256");
    }

    @Test
    void oauth2ParametersAreReadFromLowercasedKeys() {
        // Spark lowercases option keys before the connector sees them.
        Map<String, String> map = oauth2();
        map.put("oauth2.parameter.scope", "a b");
        Map<String, String> lowered = new LinkedHashMap<>();
        map.forEach((k, v) -> lowered.put(k.toLowerCase(java.util.Locale.ROOT), v));

        ConnectorOptions opts = new ConnectorOptions(lowered);
        opts.validateCommon();

        assertThat(opts.getOAuth2Parameters()).containsExactly(Map.entry("scope", "a b"));
        assertThat(opts.getOAuth2ClientSecret()).isEqualTo("s3cret");
    }

    @Test
    void oauth2SecretsAreLeftOutOfProgressDescription() {
        Map<String, String> map = oauth2();
        map.put("oauth2.tls.truststore", "/etc/ssl/idp.p12");
        map.put("oauth2.tls.truststorePassword", "changeit");

        String description = new ConnectorOptions(map).progressDescription();

        assertThat(description).contains("oauth2.clientid=spark");
        assertThat(description).doesNotContain("s3cret").doesNotContain("changeit");
    }

    @Test
    void oauth2RequiresClientIdAndSecret() {
        Map<String, String> map = oauth2();
        map.remove("oauth2.clientSecret");
        ConnectorOptions opts = new ConnectorOptions(map);

        assertThatThrownBy(opts::validateCommon)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("oauth2.clientSecret");
    }

    @Test
    void oauth2SubOptionsRequireTokenEndpoint() {
        Map<String, String> map = base();
        map.put("oauth2.parameter.scope", "x");
        ConnectorOptions opts = new ConnectorOptions(map);

        assertThatThrownBy(opts::validateCommon)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("oauth2.tokenEndpointUri");
    }

    @Test
    void oauth2CannotBeCombinedWithUsernamePassword() {
        Map<String, String> map = oauth2();
        map.put("username", "guest");
        ConnectorOptions opts = new ConnectorOptions(map);

        assertThatThrownBy(opts::validateCommon)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("username");
    }

    @Test
    void oauth2RequiresPlainSasl() {
        Map<String, String> map = oauth2();
        map.put("saslMechanism", "external");
        ConnectorOptions opts = new ConnectorOptions(map);

        assertThatThrownBy(opts::validateCommon)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("saslMechanism");
    }

    @Test
    void oauth2TokenEndpointMustBeHttpOrHttps() {
        Map<String, String> map = oauth2();
        map.put("oauth2.tokenEndpointUri", "ftp://idp.example/token");
        ConnectorOptions opts = new ConnectorOptions(map);

        assertThatThrownBy(opts::validateCommon)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("http or https");
    }

    @Test
    void oauth2TlsOptionsRequireHttps() {
        Map<String, String> map = oauth2();
        map.put("oauth2.tokenEndpointUri", "http://idp.example/token");
        map.put("oauth2.tls.ciphers", "TLS_AES_256_GCM_SHA384");
        ConnectorOptions opts = new ConnectorOptions(map);

        assertThatThrownBy(opts::validateCommon)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("oauth2.tls.*");
    }

    @Test
    void oauth2NamedGroupsNeedJava20() {
        Map<String, String> map = oauth2();
        map.put("oauth2.tls.namedGroups", "X25519MLKEM768");
        ConnectorOptions opts = new ConnectorOptions(map);

        if (Runtime.version().feature() < 20) {
            assertThatThrownBy(opts::validateCommon)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Java 20");
        } else {
            assertThatCode(opts::validateCommon).doesNotThrowAnyException();
            assertThat(opts.getOAuth2TlsNamedGroups()).containsExactly("X25519MLKEM768");
        }
    }

    @org.junit.jupiter.api.Test
    void progressDescriptionHidesOAuth2ParametersAndUriSecrets() {
        java.util.Map<String, String> map = new java.util.HashMap<>();
        map.put("endpoints", "localhost:5552");
        map.put("stream", "s");
        map.put("oauth2.tokenEndpointUri", "https://user:pw@idp.example.com/token?client_secret=leak");
        map.put("oauth2.clientId", "id");
        map.put("oauth2.clientSecret", "top-secret");
        map.put("oauth2.parameter.client_assertion", "assertion-secret");

        String description = new ConnectorOptions(map).progressDescription();

        org.assertj.core.api.Assertions.assertThat(description)
                .contains("oauth2.tokenendpointuri=https://idp.example.com/token")
                .doesNotContain("assertion-secret", "top-secret", "leak", "user:pw",
                        "oauth2.parameter");
    }
}
