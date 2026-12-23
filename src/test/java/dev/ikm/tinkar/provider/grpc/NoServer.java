package dev.ikm.tinkar.provider.grpc;

import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Points the provider at a port nothing listens on. An extension, listed before the one that starts
 * the provider: a test class's own static initializer runs after it, too late to be read, and the
 * provider would connect to whatever is running on the default port.
 */
class NoServer implements BeforeAllCallback {
    @Override
    public void beforeAll(ExtensionContext context) {
        // Port 1 refuses at once, so no test waits on a connection, and none reaches a real server.
        System.setProperty("komet.grpc.host", "localhost");
        System.setProperty("komet.grpc.port", "1");
    }
}
