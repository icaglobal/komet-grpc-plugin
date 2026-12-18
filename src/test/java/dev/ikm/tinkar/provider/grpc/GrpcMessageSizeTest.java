package dev.ikm.tinkar.provider.grpc;

import dev.ikm.tinkar.schema.PublicId;
import dev.ikm.tinkar.service.proto.IkeKnowledgeGraphGrpc;
import dev.ikm.tinkar.service.proto.KnowledgeGraphConceptRequest;
import dev.ikm.tinkar.service.proto.TinkarConceptEntityResponse;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A reply over gRPC's default 4 MB reaches Komet. Observable Entity's getEntityByPublicId reply,
 * 4,384,171 bytes for its 36,529 inferred children, used to be rejected, so the concept never
 * loaded. A real server on a free loopback port answers with a reply of that size.
 */
class GrpcMessageSizeTest {

    /** Observable Entity's reply, as Keith measured it: just over the 4 MB default. */
    private static final int OBSERVABLE_ENTITY_REPLY_BYTES = 4_384_171;

    private Server server;
    private GrpcSearchClient client;

    @BeforeEach
    void start() throws IOException {
        server = NettyServerBuilder.forAddress(new InetSocketAddress("localhost", 0))
                .addService(new IkeKnowledgeGraphGrpc.IkeKnowledgeGraphImplBase() {
                    @Override
                    public void getEntityByPublicId(KnowledgeGraphConceptRequest request,
                                                    StreamObserver<TinkarConceptEntityResponse> reply) {
                        reply.onNext(replyOf(OBSERVABLE_ENTITY_REPLY_BYTES));
                        reply.onCompleted();
                    }
                })
                .build()
                .start();
        GrpcSearchClient.initialize("localhost", server.getPort(), GrpcTlsConfig.disabled());
        client = GrpcSearchClient.get();
    }

    @AfterEach
    void stop() throws InterruptedException {
        client.close();
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void aReplyOverFourMegabytes_arrives() {
        TinkarConceptEntityResponse response = client.getEntityByPublicId(PublicId.getDefaultInstance());

        assertTrue(response.getSerializedSize() > 4 * 1024 * 1024, "the reply is over gRPC's 4 MB default");
        assertTrue(response.getSuccess());
        assertEquals(OBSERVABLE_ENTITY_REPLY_BYTES, response.getSerializedSize(), 16);
    }

    /** A successful reply padded to about the given size; the padding stands in for the entities. */
    private static TinkarConceptEntityResponse replyOf(int bytes) {
        return TinkarConceptEntityResponse.newBuilder()
                .setSuccess(true)
                .setErrorMessage("x".repeat(bytes - 8))
                .build();
    }
}
