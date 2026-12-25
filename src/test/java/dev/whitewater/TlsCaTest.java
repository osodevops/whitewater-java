package dev.whitewater;

import dev.whitewater.internal.Transport;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;

class TlsCaTest {

    @Test
    void rejectsBlankAndInvalidCaPem() {
        assertThrows(IllegalArgumentException.class, () -> Transport.buildSslContextFromPem(""));
        assertThrows(IllegalArgumentException.class, () -> Transport.buildSslContextFromPem("not-a-pem"));
        assertThrows(IllegalArgumentException.class, () -> WhitewaterClient.builder()
                .endpoints(URI.create("https://localhost:7371"))
                .apiKey("k")
                .tlsCaPem("invalid-pem")
                .build());
    }

    @Test
    void rejectsMissingCaCertPath() {
        assertThrows(IllegalArgumentException.class, () -> WhitewaterClient.builder()
                .endpoints(URI.create("https://localhost:7371"))
                .apiKey("k")
                .tlsCaCertPath(Path.of("/nonexistent/whitewater-ca.pem")));
    }
}
