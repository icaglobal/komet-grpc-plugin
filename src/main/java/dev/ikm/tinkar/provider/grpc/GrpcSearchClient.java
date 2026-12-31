/*
 * Copyright © 2015 Integrated Knowledge Management (support@ikm.dev)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.ikm.tinkar.provider.grpc;

import dev.ikm.tinkar.entity.changeset.SchemaIds;
import dev.ikm.tinkar.schema.PublicId;
import dev.ikm.tinkar.schema.TinkarMsg;
import dev.ikm.tinkar.service.proto.CommitEntitiesRequest;
import dev.ikm.tinkar.service.proto.CommitEntitiesResponse;
import dev.ikm.tinkar.service.proto.SearchSortOption;
import dev.ikm.tinkar.service.proto.TinkarConceptEntityResponse;
import dev.ikm.tinkar.service.proto.TinkarConceptIdRequest;
import dev.ikm.tinkar.service.proto.TinkarConceptSearchWithSortRequest;
import dev.ikm.tinkar.service.proto.TinkarConceptSearchWithSortResponse;
import dev.ikm.tinkar.service.proto.TinkarConceptSemanticsResponse;
import dev.ikm.tinkar.service.proto.HealthCheckRequest;
import dev.ikm.tinkar.service.proto.HealthCheckResponse;
import dev.ikm.tinkar.service.proto.HealthGrpc;
import dev.ikm.tinkar.service.proto.IkeGraphRAGGrpc;
import dev.ikm.tinkar.service.proto.IkeKnowledgeGraphGrpc;
import dev.ikm.tinkar.service.proto.KnowledgeGraphConceptRequest;
import dev.ikm.tinkar.service.proto.ListPatternMembersRequest;
import dev.ikm.tinkar.service.proto.ListPatternMembersResponse;
import dev.ikm.tinkar.service.proto.ListPatternsRequest;
import dev.ikm.tinkar.service.proto.ListPatternsResponse;
import dev.ikm.tinkar.service.proto.TinkarSemanticInfoResponse;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Manages a gRPC channel to a running tinkar-core service and exposes
 * concept-search operations. Configured via system properties:
 * <ul>
 *   <li>{@code komet.grpc.host} – hostname (default: {@code localhost})</li>
 *   <li>{@code komet.grpc.port} – port number (default: {@code 9090})</li>
 *   <li>{@code komet.grpc.tls} – {@code true} to use TLS instead of plaintext</li>
 *   <li>{@code komet.grpc.tls.ca} – PEM certificate to trust; implies TLS</li>
 *   <li>{@code komet.grpc.tls.authority} – override hostname verification</li>
 * </ul>
 * Call {@link #initialize(String, int)} once at startup, then access via {@link #get()}.
 * See {@link GrpcTlsConfig} for what the TLS settings mean.
 */
public class GrpcSearchClient implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(GrpcSearchClient.class);

    private static volatile GrpcSearchClient instance;

    private final ManagedChannel channel;
    /** Tier 1: search. */
    private final IkeGraphRAGGrpc.IkeGraphRAGBlockingStub graphRagStub;
    /** Tier 2: concept and semantic detail. */
    private final IkeKnowledgeGraphGrpc.IkeKnowledgeGraphBlockingStub knowledgeGraphStub;
    /** Whether the server is answering. Every call reports to it; only background reads ask it. */
    private final ConnectionBreaker breaker;

    /** Longest a read behind a view waits: there may be thousands, each holding a thread. */
    private static final long BACKGROUND_READ_SECONDS = 30;
    /** Longest a read someone asked for waits, a search or opening a concept. */
    private static final long REQUESTED_READ_SECONDS = 120;
    /** Longest one question to a server that was away waits, connecting included. */
    private static final long PROBE_SECONDS = 5;

    /**
     * Registers gRPC's default name-resolver and load-balancer providers explicitly.
     *
     * <p>gRPC normally discovers these through {@link java.util.ServiceLoader}, which is inert
     * here: this jar is a NAMED module, and a named module resolves services from
     * {@code provides} clauses only — never from {@code META-INF/services}. A {@code provides}
     * clause is impossible because the implementations are merged in by maven-shade-plugin at
     * package time, after module-info is compiled ("service implementation must be defined in
     * the same module as the provides directive").
     *
     * <p>gRPC's own hard-coded fallback does not rescue it either: the registries look up
     * {@code io.grpc.internal.*} providers reflectively, and that path yields nothing in this
     * module layer. Registering the two providers directly makes channel construction
     * independent of discovery altogether.
     *
     * <p>Idempotent: {@code register} replaces an equal provider, and this runs once per client.
     */
    private static void registerDefaultProviders() {
        io.grpc.NameResolverRegistry.getDefaultRegistry()
                .register(new io.grpc.internal.DnsNameResolverProvider());
        io.grpc.LoadBalancerRegistry.getDefaultRegistry()
                .register(new io.grpc.internal.PickFirstLoadBalancerProvider());
    }

    /**
     * The largest reply this client accepts. gRPC's default is 4 MB, and a concept with a very wide
     * hierarchy outgrows it: Observable Entity's one inferred navigation version lists 36,529
     * children, and its getEntityByPublicId reply came to 4,384,171 bytes, so Komet rejected it and
     * the concept never loaded. 64 MB leaves room for wider ones; the service already accepts
     * up to 512 MB inbound (grpc.server.max-inbound-message-size).
     */
    static final int MAX_INBOUND_MESSAGE_BYTES = 64 * 1024 * 1024;

    private GrpcSearchClient(String host, int port, GrpcTlsConfig tls) {
        registerDefaultProviders();
        // NettyChannelBuilder directly, not ManagedChannelBuilder.forAddress(): the latter
        // resolves a transport through the ManagedChannelProvider SPI, which cannot work from
        // this jar. ServiceLoader is inert (named module, see above), and grpc's hard-coded
        // fallback in ManagedChannelRegistry looks for the UNSHADED name
        // io.grpc.netty.NettyChannelProvider while the shaded artifact supplies
        // io.grpc.netty.shaded.io.grpc.netty.NettyChannelProvider. Naming the builder skips
        // provider discovery entirely.
        NettyChannelBuilder builder = NettyChannelBuilder.forAddress(host, port)
                // A reasoner call can sit silent for minutes between phase events. Without pings a
                // dropped connection in that gap goes unnoticed and the call waits forever. Only
                // while a call is active, and no more often than the server permits
                // (grpc.server.permit-keep-alive-time), or it answers with GOAWAY.
                .keepAliveTime(60, TimeUnit.SECONDS)
                .keepAliveTimeout(20, TimeUnit.SECONDS)
                .keepAliveWithoutCalls(false)
                .maxInboundMessageSize(MAX_INBOUND_MESSAGE_BYTES);
        applyTransportSecurity(builder, tls);
        if (tls.authorityOverride() != null) {
            builder.overrideAuthority(tls.authorityOverride());
        }
        this.channel = builder.build();
        this.graphRagStub = IkeGraphRAGGrpc.newBlockingStub(channel);
        this.knowledgeGraphStub = IkeKnowledgeGraphGrpc.newBlockingStub(channel);
        this.breaker = new ConnectionBreaker(this::serverIsServing, () -> {
            GrpcPrimitiveDataService.reconnected();
            OutageNotice.reconnected();
        }, Duration.ofSeconds(1), Duration.ofSeconds(15));
        LOG.info("gRPC client initialised → {}:{} [{}]", host, port, tls.describe());
    }

    /**
     * Selects plaintext or TLS on the builder.
     *
     * <p>The SslContext comes from the SHADED {@code GrpcSslContexts}, matching the shaded
     * {@code NettyChannelBuilder} it is handed to. Mixing the shaded builder with an unshaded
     * context fails at runtime with a confusing type error, because they are different classes
     * that merely share a simple name.
     *
     * <p>No SslProvider is named: gRPC prefers the bundled tcnative/boringssl native and falls
     * back to the JDK provider, and both are viable here — the JDK has supported ALPN, which
     * gRPC requires, since Java 9.
     */
    private static void applyTransportSecurity(NettyChannelBuilder builder, GrpcTlsConfig tls) {
        if (!tls.enabled()) {
            builder.usePlaintext();
            return;
        }
        if (tls.caCertPath() == null) {
            // Validate against the JDK default trust store — the public-CA case.
            builder.useTransportSecurity();
            return;
        }
        File ca = new File(tls.caCertPath());
        if (!ca.isFile()) {
            throw new IllegalStateException("gRPC TLS trust material not found: "
                    + ca.getAbsolutePath()
                    + " (set " + GrpcTlsConfig.CA_PROPERTY + " to a readable PEM certificate,"
                    + " or unset it to use the JDK trust store)");
        }
        try {
            SslContext sslContext = GrpcSslContexts.forClient().trustManager(ca).build();
            builder.sslContext(sslContext);
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Failed to build the gRPC TLS context from " + ca.getAbsolutePath(), e);
        }
    }

    /**
     * Creates and registers the singleton client, taking transport security from the
     * {@code komet.grpc.tls*} system properties.
     *
     * @param host gRPC server hostname
     * @param port gRPC server port
     */
    public static void initialize(String host, int port) {
        initialize(host, port, GrpcTlsConfig.fromSystemProperties());
    }

    /**
     * Creates and registers the singleton client with explicit transport security. Used when
     * the caller already knows the transport — for example a service URL carrying a
     * {@code grpcs://} scheme — rather than inferring it from system properties.
     *
     * @param host gRPC server hostname
     * @param port gRPC server port
     * @param tls  transport security settings
     */
    public static void initialize(String host, int port, GrpcTlsConfig tls) {
        instance = new GrpcSearchClient(host, port, tls);
    }

    /**
     * The channel this client owns, for stubs of other services on the same server.
     *
     * <p>Exposed rather than duplicated: a second channel would mean a second connection, a
     * second TLS handshake, and separate lifecycle to shut down. Callers must not close it —
     * {@link #close()} owns that.
     */
    ManagedChannel channel() {
        return channel;
    }

    /**
     * Asks the server's health check whether it is serving. A server that has no health check answers
     * with an error, which shows that it is there; one that says it is not serving is still away.
     *
     * <p>Waits for the connection rather than failing at once: gRPC's own wait between connection
     * attempts grows to two minutes, and is cut short here so a server that is back is noticed.
     */
    private boolean serverIsServing() {
        try {
            channel.resetConnectBackoff();
            HealthCheckResponse health = HealthGrpc.newBlockingStub(channel)
                    .withWaitForReady().withDeadlineAfter(PROBE_SECONDS, TimeUnit.SECONDS)
                    .check(HealthCheckRequest.getDefaultInstance());
            return health.getStatus() == HealthCheckResponse.ServingStatus.SERVING;
        } catch (StatusRuntimeException e) {
            return !isUnanswered(e) && e.getStatus().getCode() != Status.Code.CANCELLED;
        } catch (RuntimeException e) {
            LOG.debug("Could not ask whether the server is back: {}", e.toString());
            return false;
        }
    }

    /** Whether a call failed because the server gave no answer, rather than answering with an error. */
    static boolean isUnanswered(StatusRuntimeException e) {
        return switch (e.getStatus().getCode()) {
            case UNAVAILABLE, DEADLINE_EXCEEDED -> true;
            default -> false;
        };
    }

    /**
     * The failure as callers outside this plugin can tell it: they cannot see gRPC's classes, which
     * are shaded into it. A call the server did not answer becomes an {@link UncheckedIOException}.
     */
    static RuntimeException forCallers(StatusRuntimeException e) {
        return isUnanswered(e)
                ? new UncheckedIOException(new IOException("The server did not answer: " + e.getStatus(), e))
                : e;
    }

    /**
     * Whether a failure may well not happen again if the call is repeated: the server was away or
     * slow, or the call was cut off. Anything else, a reply over the size limit or one that cannot
     * be read, would fail the same way next time.
     */
    static boolean mayPass(Exception e) {
        return e instanceof StatusRuntimeException status && switch (status.getStatus().getCode()) {
            case UNAVAILABLE, DEADLINE_EXCEEDED, CANCELLED, ABORTED, INTERNAL -> true;
            default -> false;
        };
    }

    /** Makes a call, telling the breaker whether the server answered it. */
    private <T> T call(Supplier<T> call) {
        try {
            T response = call.get();
            breaker.answered();
            return response;
        } catch (StatusRuntimeException e) {
            if (isUnanswered(e)) {
                breaker.unanswered(e.getStatus().getCode() == Status.Code.UNAVAILABLE);
            } else if (e.getStatus().getCode() != Status.Code.CANCELLED) {
                breaker.answered();
            }
            throw e;
        }
    }

    /** As {@link #call}, but fails at once, without calling, while the server is away. */
    private <T> T backgroundRead(Supplier<T> call) {
        if (breaker.isOpen()) {
            throw Status.UNAVAILABLE.withDescription("not asked: the server is not answering").asRuntimeException();
        }
        return call(call);
    }

    private IkeKnowledgeGraphGrpc.IkeKnowledgeGraphBlockingStub graph(long seconds) {
        return knowledgeGraphStub.withDeadlineAfter(seconds, TimeUnit.SECONDS);
    }

    /** Whether the server has stopped answering, so background reads are failing without being sent. */
    boolean serverIsAway() {
        return breaker.isOpen();
    }

    /** Has the server asked until it answers, since the user was told that it does not. */
    void watchForReturn() {
        breaker.watch();
    }

    /** Records that the server answered a call made on {@link #channel()} by another client. */
    void serverAnswered() {
        breaker.answered();
    }

    /**
     * Returns {@code true} when the client has been initialised: Komet is in gRPC mode.
     *
     * <p>This says nothing of whether the server is answering. Callers take {@code false} to mean a
     * local datastore, and the commit forwarder would then drop an edit as already saved.
     */
    public static boolean isAvailable() {
        return instance != null;
    }

    /** Returns the singleton client, or {@code null} if not yet initialised. */
    public static GrpcSearchClient get() {
        return instance;
    }

    /**
     * Calls {@code TinkarSearchService.ConceptSearchWithSort} on the remote service.
     *
     * @param query      free-text search string
     * @param maxResults maximum number of results to return
     * @param sortBy     sort order for results
     * @return the response from the server
     */
    public TinkarConceptSearchWithSortResponse conceptSearchWithSort(
            String query, int maxResults, SearchSortOption sortBy) {

        TinkarConceptSearchWithSortRequest request = TinkarConceptSearchWithSortRequest.newBuilder()
                .setQuery(query)
                .setMaxResults(maxResults)
                .setSortBy(sortBy)
                .build();
        return call(() -> graphRagStub.withDeadlineAfter(REQUESTED_READ_SECONDS, TimeUnit.SECONDS)
                .conceptSearchWithSort(request));
    }

    /**
     * Calls {@code IkeKnowledgeGraph.LoadConceptEntityGraph} on the remote service.
     * Returns the full entity graph (concept + semantics + patterns + stamps) so the
     * caller can load them into a local entity store and display concept details.
     *
     * @param publicId the concept's public ID (list of UUIDs)
     * @return the response with all related TinkarMsg entities, or an error response
     */
    public TinkarConceptEntityResponse loadConceptEntityGraph(PublicId publicId) {
        // Tier 2 takes the coordinate-aware request; leaving coordinate_override unset
        // means the service resolves with its own defaults, which is what this call wants.
        KnowledgeGraphConceptRequest request = KnowledgeGraphConceptRequest.newBuilder()
                .setPublicId(publicId)
                .build();
        return call(() -> graph(REQUESTED_READ_SECONDS).loadConceptEntityGraph(request));
    }

    /**
     * Calls {@code IkeKnowledgeGraph.InspectConcept} on the remote service.
     * Returns every semantic attached to the concept, each with its pattern name and
     * named field values — the discovery counterpart to {@link #getSemanticInfo}, which
     * requires a semantic's UUID up front.
     *
     * @param publicId the concept's public ID (list of UUIDs)
     * @return the response listing the concept's semantics, or an error response
     */
    public TinkarConceptSemanticsResponse inspectConcept(PublicId publicId) {
        // Tier 2 takes the coordinate-aware request; leaving coordinate_override unset
        // means the service resolves with its own defaults, which is what this call wants.
        KnowledgeGraphConceptRequest request = KnowledgeGraphConceptRequest.newBuilder()
                .setPublicId(publicId)
                .build();
        return call(() -> graph(REQUESTED_READ_SECONDS).inspectConcept(request));
    }

    /**
     * Calls {@code IkeKnowledgeGraph.GetSemanticInfo} on the remote service.
     * Returns the field values, pattern name, and STAMP info for a single semantic instance,
     * fetched by the semantic's own public ID — as opposed to {@link #conceptSearchWithSort}
     * or {@code InspectConcept}, which operate at concept granularity.
     *
     * @param publicId the semantic's public ID (list of UUIDs)
     * @return the response with the semantic's field-level detail, or an error response
     */
    public TinkarSemanticInfoResponse getSemanticInfo(PublicId publicId) {
        // Tier 2 takes the coordinate-aware request; leaving coordinate_override unset
        // means the service resolves with its own defaults, which is what this call wants.
        KnowledgeGraphConceptRequest request = KnowledgeGraphConceptRequest.newBuilder()
                .setPublicId(publicId)
                .build();
        return call(() -> graph(REQUESTED_READ_SECONDS).getSemanticInfo(request));
    }

    /**
     * Calls {@code IkeKnowledgeGraph.ListPatterns}: every pattern in the remote store, with its
     * descriptions and stamps.
     */
    public ListPatternsResponse listPatterns() {
        return backgroundRead(() -> graph(BACKGROUND_READ_SECONDS).listPatterns(ListPatternsRequest.getDefaultInstance()));
    }

    /**
     * Calls {@code IkeKnowledgeGraph.ListPatternMembers}: one page of a pattern's members and the
     * pattern's total member count.
     *
     * @param pattern the pattern's public id
     * @param offset  how many matching members to skip
     * @param limit   how many to return; the server caps it
     * @param text    optional: only members whose referenced component's description contains this
     */
    public ListPatternMembersResponse listPatternMembers(PublicId pattern, int offset, int limit, String text) {
        return listPatternMembers(pattern, offset, limit, text, null);
    }

    /**
     * As {@link #listPatternMembers(PublicId, int, int, String)}, optionally only the members that
     * refer to {@code referencedComponent}.
     */
    public ListPatternMembersResponse listPatternMembers(PublicId pattern, int offset, int limit, String text,
                                                        PublicId referencedComponent) {
        ListPatternMembersRequest.Builder request = ListPatternMembersRequest.newBuilder()
                .setPatternId(pattern)
                .setOffset(offset)
                .setLimit(limit);
        if (text != null && !text.isBlank()) {
            request.setReferencedComponentText(text);
        }
        if (referencedComponent != null) {
            request.setReferencedComponentId(referencedComponent);
        }
        ListPatternMembersRequest built = request.build();
        return backgroundRead(() -> graph(BACKGROUND_READ_SECONDS).listPatternMembers(built));
    }

    /**
     * Calls {@code IkeKnowledgeGraph.GetEntityByPublicId} on the remote service.
     * Returns a single entity plus its version stamps — used as a cache-miss fallback
     * by {@link GrpcPrimitiveDataService}.
     *
     * @param publicId the entity's public ID (list of UUIDs)
     * @return the response with the entity and its stamps, or an error response
     */
    public TinkarConceptEntityResponse getEntityByPublicId(PublicId publicId) {
        // Tier 2 takes the coordinate-aware request; leaving coordinate_override unset
        // means the service resolves with its own defaults, which is what this call wants.
        KnowledgeGraphConceptRequest request = KnowledgeGraphConceptRequest.newBuilder()
                .setPublicId(publicId)
                .build();
        return backgroundRead(() -> graph(BACKGROUND_READ_SECONDS).getEntityByPublicId(request));
    }

    /**
     * Commits locally-authored entities to the server's store as one transaction.
     *
     * <p>The write counterpart to {@link #getEntityByPublicId}. In gRPC mode the local store is
     * ephemeral, so an edit that is not sent here is lost when the client exits.
     *
     * @param entities        the entities in one client transaction, already serialized
     * @param transactionName names the server-side transaction for audit
     * @return the outcome, including the server-assigned commit time
     */
    public CommitEntitiesResponse commitEntities(List<TinkarMsg> entities, String transactionName) {
        CommitEntitiesRequest request = CommitEntitiesRequest.newBuilder()
                .addAllEntities(entities)
                .setTransactionName(transactionName)
                .build();
        // Always tried, and with no deadline: one that ran out would report as failed an edit the
        // server may have saved. Keep-alive ends the call if the connection is lost.
        return call(() -> knowledgeGraphStub.commitEntities(request));
    }

    @Override
    public void close() {
        breaker.close();
        try {
            channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
            LOG.info("gRPC channel shut down");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            channel.shutdownNow();
        }
    }
}
