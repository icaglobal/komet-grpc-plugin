package dev.ikm.tinkar.provider.grpc;

import dev.ikm.tinkar.fixtures.PrimitiveDataServiceConformance;
import dev.ikm.tinkar.fixtures.WithKeyValueProvider;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * The provider conformance suite (tinkar-core test-fixtures) against the gRPC provider. Every
 * store operation the suite exercises runs on the provider's local session store; the server is
 * reached only to fetch an entity missing from it, and for search. So no server is started: the
 * provider is pointed at a port nothing listens on, and a fetch for an entity it never stored
 * finds nothing, as it would on a server that does not have it.
 */
@ExtendWith(NoServer.class)
@WithKeyValueProvider(controllerClass = GrpcPrimitiveDataService.Controller.class)
class GrpcConformanceTest extends PrimitiveDataServiceConformance {
}
