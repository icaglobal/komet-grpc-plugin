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

import java.io.File;
import java.util.Arrays;
import dev.ikm.tinkar.common.service.TrackingCallable;
import dev.ikm.tinkar.common.service.EntityCountSummary;
import dev.ikm.tinkar.common.service.RemoteChangesetService;
import dev.ikm.tinkar.entity.changeset.SchemaIds;
import dev.ikm.tinkar.common.service.PrimitiveDataSearchResult;
import dev.ikm.tinkar.common.service.ProviderController;
import dev.ikm.tinkar.common.service.RemoteConceptSearchService;
import dev.ikm.tinkar.common.service.RemoteReasonerService;
import dev.ikm.tinkar.common.service.ServiceExclusionGroup;
import dev.ikm.tinkar.common.service.ServiceLifecyclePhase;
import dev.ikm.tinkar.entity.EntityService;
import dev.ikm.tinkar.entity.transform.TinkarSchemaToEntityTransformer;
import dev.ikm.tinkar.common.service.SearchService;
import dev.ikm.tinkar.schema.PublicId;
import dev.ikm.tinkar.service.proto.SearchSortOption;
import dev.ikm.tinkar.service.proto.TinkarConceptEntityResponse;
import dev.ikm.tinkar.service.proto.TinkarConceptSearchWithSortResponse;
import dev.ikm.tinkar.service.proto.TinkarConceptSemanticInfo;
import dev.ikm.tinkar.service.proto.TinkarConceptSemanticsResponse;
import dev.ikm.tinkar.service.proto.TinkarSemanticInfoResponse;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.list.ImmutableList;

import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Implementation of {@link SearchService} and {@link RemoteConceptSearchService} that
 * delegates search calls to a remote tinkar-core gRPC service via {@link GrpcSearchClient}.
 *
 * <p>This is the plug-in point for gRPC-backed search. When the application is started
 * with {@code -Dkomet.grpc.port}, this service is activated via {@link #initialize}.
 * Downstream code discovers it as a {@link RemoteConceptSearchService} via
 * {@code ServiceLifecycleManager.get().getRunningService(RemoteConceptSearchService.class)}
 * and calls {@link #searchGrouped} or {@link #searchFlat} instead of the local Lucene path.
 *
 * <p>The {@link #search} method satisfies the {@link SearchService} contract but returns
 * an empty array — all meaningful results come through the typed methods that carry
 * grouped/semantic structure back from the service.
 */
public class GrpcSearchService implements SearchService, RemoteConceptSearchService, RemoteChangesetService,
        RemoteReasonerService {

    private static final Logger LOG = LoggerFactory.getLogger(GrpcSearchService.class);

    private static volatile GrpcSearchService INSTANCE;

    private GrpcSearchService() {}

    /**
     * Activates gRPC search mode by initializing the underlying {@link GrpcSearchClient},
     * taking transport security from the {@code komet.grpc.tls*} system properties.
     * Must be called once at startup before any search calls.
     */
    public static void initialize(String host, int port) {
        initialize(host, port, GrpcTlsConfig.fromSystemProperties());
    }

    /**
     * Activates gRPC search mode with explicit transport security, for a caller that already
     * knows the transport — e.g. a service URL carrying a {@code grpcs://} scheme.
     */
    public static void initialize(String host, int port, GrpcTlsConfig tls) {
        GrpcSearchClient.initialize(host, port, tls);
        INSTANCE = new GrpcSearchService();
        LOG.info("GrpcSearchService initialized → {}:{} [{}]", host, port, tls.describe());
    }

    /**
     * Returns {@code true} when gRPC mode has been initialized and is ready.
     */
    public static boolean isActive() {
        return INSTANCE != null && GrpcSearchClient.isAvailable();
    }

    /**
     * Returns the active singleton, or throws if not initialized.
     */
    public static GrpcSearchService get() {
        if (INSTANCE == null) {
            throw new IllegalStateException("GrpcSearchService not initialized — pass -Dkomet.grpc.port to activate");
        }
        return INSTANCE;
    }

    /**
     * Performs a search returning grouped results (TOP_COMPONENT modes).
     */
    @Override
    public List<GroupedResult> searchGrouped(String query, int maxResults, SortOption sortOption) {
        SearchSortOption protoSort = toProtoSort(sortOption);
        var response = search(query, maxResults, protoSort);
        return response.getGroupedResultsList().stream()
                .map(g -> new GroupedResult(
                        uuidTexts(g.getPublicId()),
                        g.getFullyQualifiedName(),
                        g.getPreferredName(),
                        g.getHighlightedName(),
                        g.getActive(),
                        g.getTopScore(),
                        g.getMatchingSemanticsList().stream()
                                .map(m -> new MatchingSemantic(
                                        uuidTexts(m.getPublicId()), m.getHighlightedText(),
                                        m.getPlainText(), m.getScore()))
                                .toList()))
                .toList();
    }

    /**
     * Has the server search.
     *
     * @throws java.io.UncheckedIOException when the server does not answer
     * @throws IllegalStateException        when it answers that the search failed
     */
    static TinkarConceptSearchWithSortResponse search(String query, int maxResults, SearchSortOption sort) {
        TinkarConceptSearchWithSortResponse response;
        try {
            response = GrpcSearchClient.get().conceptSearchWithSort(query, maxResults, sort);
        } catch (StatusRuntimeException e) {
            if (GrpcSearchClient.isUnanswered(e)) {
                OutageNotice.userTold();
                throw GrpcSearchClient.forCallers(e);
            }
            throw new IllegalStateException(ServerReasons.forUser(e), e);
        }
        if (!response.getSuccess()) {
            LOG.error("The server failed to search for '{}': {}", query, response.getErrorMessage());
            throw new IllegalStateException(ServerReasons.forUser(response.getErrorMessage()));
        }
        return response;
    }

    /** A wire public id's UUIDs as text, as the plugin's results carry them; empty when it has none. */
    private static List<String> uuidTexts(PublicId publicId) {
        return SchemaIds.hasUuids(publicId)
                ? Arrays.stream(SchemaIds.uuids(publicId)).map(UUID::toString).toList()
                : List.of();
    }

    /**
     * Performs a search returning flat semantic results (SEMANTIC modes).
     */
    @Override
    public List<SemanticResult> searchFlat(String query, int maxResults, SortOption sortOption) {
        SearchSortOption protoSort = toProtoSort(sortOption);
        var response = search(query, maxResults, protoSort);
        return response.getResultsList().stream()
                .map(r -> new SemanticResult(
                        uuidTexts(r.getPublicId()),
                        r.getFullyQualifiedName(),
                        r.getHighlightedText(),
                        r.getActive(),
                        r.getScore()))
                .toList();
    }

    /**
     * Fetches the full entity graph for a concept from the gRPC service and loads it into
     * the local entity store (ephemeral provider in gRPC mode).  After this call returns,
     * {@code EntityHandle.get(nid)} will find the concept and all its semantics, patterns, and
     * stamps.
     *
     * <p>The server is expected to implement {@code LoadConceptEntityGraph} and return
     * the concept's ConceptChronology, SemanticChronologies, PatternChronologies, and
     * StampChronologies as a list of {@code TinkarMsg} objects.
     *
     * @param publicIds the concept's public UUIDs (from a search result)
     * @return the local NID assigned to the concept after loading
     * @throws IllegalStateException    if gRPC is not initialized
     * @throws StatusRuntimeException   if the server call fails (e.g. UNIMPLEMENTED)
     */
    @Override
    public long loadConceptWithSemantics(List<UUID> publicIds) {
        if (!isActive()) {
            throw new IllegalStateException("GrpcSearchService not initialized");
        }
        PublicId protoPublicId = SchemaIds.toSchema(publicIds.toArray(UUID[]::new));
        TinkarConceptEntityResponse response =
                GrpcSearchClient.get().loadConceptEntityGraph(protoPublicId);
        if (!response.getSuccess()) {
            throw new RuntimeException("LoadConceptEntityGraph failed: " + response.getErrorMessage());
        }
        TinkarSchemaToEntityTransformer transformer = TinkarSchemaToEntityTransformer.getInstance();
        for (dev.ikm.tinkar.schema.TinkarMsg msg : response.getEntitiesList()) {
            transformer.transform(
                    msg,
                    entity -> EntityService.get().putEntity(entity),
                    stamp  -> EntityService.get().putEntity(stamp));
        }
        long nid = EntityService.get().nidForUuids(publicIds.toArray(new UUID[0]));
        // Every semantic of the concept came with it: a pattern it has none of need not be asked.
        if (dev.ikm.tinkar.common.service.PrimitiveData.get() instanceof GrpcPrimitiveDataService store) {
            store.markSemanticsComplete(nid);
        }
        return nid;
    }

    /**
     * One semantic field: its name (the field's meaning concept, from the governing pattern's
     * field definitions) and its formatted value.
     */
    public record NamedField(String name, String value) {}

    /**
     * A single semantic instance — the result of {@link #semanticInfo} and the element type of
     * {@link #conceptSemantics}.
     *
     * @param patternName the semantic's governing pattern (e.g. "Test Performed Pattern")
     * @param semanticId  the semantic's own UUID, usable with {@link #semanticInfo}
     * @param fields      the field values, each paired with its field name
     */
    public record SemanticInfo(String patternName, String semanticId, List<NamedField> fields) {}

    /**
     * Fetches the field values of a single semantic instance from the gRPC service, by the
     * semantic's own public ID — not the concept it's attached to. Use this (rather than
     * {@link #searchGrouped}/{@link #loadConceptWithSemantics}) when a UUID identifies a
     * semantic/pattern instance directly, e.g. a Test Performed record or a comment.
     *
     * @param publicId the semantic's public UUID
     * @return the semantic's pattern name and named field values
     * @throws IllegalStateException if gRPC is not initialized
     * @throws RuntimeException      if the server reports failure (including "not found")
     */
    public SemanticInfo semanticInfo(UUID publicId) {
        if (!isActive()) {
            throw new IllegalStateException("GrpcSearchService not initialized");
        }
        PublicId protoPublicId = SchemaIds.toSchema(publicId);
        TinkarSemanticInfoResponse response = GrpcSearchClient.get().getSemanticInfo(protoPublicId);
        if (!response.getSuccess()) {
            throw new RuntimeException("GetSemanticInfo failed: " + response.getErrorMessage());
        }
        return toSemanticInfo(response.getSemantic());
    }

    /**
     * Lists every semantic attached to a concept, each with its pattern name, own UUID, and
     * named field values. This is the discovery step {@link #semanticInfo} lacks: it turns a
     * concept into the set of semantic instances hanging off it, so structured data (Test
     * Performed records, identifiers, comments, …) is reachable from a concept alone.
     *
     * @param conceptId     the concept's public UUID
     * @param patternFilter optional case-insensitive substring matched against the pattern
     *                      name; null or blank returns every semantic
     * @return the concept's semantics, filtered when a pattern filter is given
     * @throws IllegalStateException if gRPC is not initialized
     * @throws RuntimeException      if the server reports failure
     */
    public List<SemanticInfo> conceptSemantics(UUID conceptId, String patternFilter) {
        if (!isActive()) {
            throw new IllegalStateException("GrpcSearchService not initialized");
        }
        PublicId protoPublicId = SchemaIds.toSchema(conceptId);
        TinkarConceptSemanticsResponse response = GrpcSearchClient.get().inspectConcept(protoPublicId);
        if (!response.getSuccess()) {
            throw new RuntimeException("InspectConcept failed: " + response.getErrorMessage());
        }
        String filter = (patternFilter == null || patternFilter.isBlank())
                ? null : patternFilter.trim().toLowerCase();
        return response.getSemanticsList().stream()
                .filter(s -> filter == null || s.getPatternName().toLowerCase().contains(filter))
                .map(GrpcSearchService::toSemanticInfo)
                .toList();
    }

    /**
     * Adapts a proto semantic to {@link SemanticInfo}, preferring the server's named fields and
     * falling back to positional names when talking to a server that predates them.
     */
    /** UUID text by {@link UUID#compareTo}; text that is not a UUID after every UUID, by text. */
    private static final Comparator<String> BY_UUID = Comparator
            .comparing(GrpcSearchService::uuidOrNull, Comparator.nullsLast(Comparator.<UUID>naturalOrder()))
            .thenComparing(Comparator.naturalOrder());

    private static UUID uuidOrNull(String text) {
        try {
            return UUID.fromString(text);
        } catch (IllegalArgumentException notAUuid) {
            return null;
        }
    }

    private static SemanticInfo toSemanticInfo(TinkarConceptSemanticInfo semantic) {
        List<NamedField> fields;
        if (semantic.getNamedFieldsCount() > 0) {
            fields = semantic.getNamedFieldsList().stream()
                    .map(f -> new NamedField(f.getName(), f.getValue()))
                    .toList();
        } else {
            List<NamedField> positional = new java.util.ArrayList<>();
            List<dev.ikm.tinkar.schema.Field> raw = semantic.getFieldsList();
            for (int i = 0; i < raw.size(); i++) {
                positional.add(new NamedField("field " + i, raw.get(i).getStringValue()));
            }
            fields = List.copyOf(positional);
        }
        // The server sends every UUID of the semantic's public id; the least stands for it, so
        // the text does not depend on the order they are listed in (PublicId.leastUuid()).
        String semanticId = SchemaIds.hasUuids(semantic.getSemanticPublicId())
                ? Arrays.stream(SchemaIds.uuids(semantic.getSemanticPublicId())).min(Comparator.naturalOrder()).map(UUID::toString).orElse("")
                : "";
        return new SemanticInfo(semantic.getPatternName(), semanticId, fields);
    }

    // --- RemoteReasonerService contract ---

    /**
     * Runs the reasoner on the remote service and adapts the result to the SPI's shape.
     *
     * <p>The classification and the writing of inferred results both happen server-side; this
     * only triggers it and reports what came back. In gRPC mode the local entity store is
     * ephemeral, so there is nothing here for a local reasoner to run against.
     */
    @Override
    public EntityCountSummary importChangeset(File changeset, RemoteChangesetService.ProgressListener listener,
                                              TrackingCallable<?> tracker) {
        return GrpcChangesetClient.importChangeset(changeset, listener, tracker);
    }

    @Override
    public EntityCountSummary exportChangeSet(File target, long fromEpochMillis, long toEpochMillis,
                                              RemoteChangesetService.ProgressListener listener,
                                              TrackingCallable<?> tracker) {
        return GrpcChangesetClient.exportChangeSet(target, fromEpochMillis, toEpochMillis, listener, tracker);
    }

    @Override
    public EntityCountSummary exportMembership(File target, List<dev.ikm.tinkar.common.id.PublicId> membershipTags,
                                               RemoteChangesetService.ProgressListener listener,
                                               TrackingCallable<?> tracker) {
        return GrpcChangesetClient.exportMembership(target, membershipTags, listener, tracker);
    }

    @Override
    public RemoteReasonerOutcome runFullReasoner(PhaseListener listener) {
        return runFullReasoner(listener, null);
    }

    @Override
    public RemoteReasonerOutcome runFullReasoner(PhaseListener listener,
                                                 dev.ikm.tinkar.common.service.TrackingCallable<?> tracker) {
        GrpcReasonerClient.ReasonerOutcome outcome = GrpcReasonerClient.runReasoner(
                listener == null ? null : listener::onPhase, tracker);
        // The run wrote to the server's store, so what this session already holds is out of date.
        GrpcPrimitiveDataService.provider().refreshAfterReasoner(
                outcome.conceptsWithInferredChanges(), outcome.conceptsWithNavigationChanges());
        return new RemoteReasonerOutcome(
                outcome.classifiedConceptCount(),
                outcome.conceptsWithInferredChanges(),
                outcome.conceptsWithNavigationChanges(),
                outcome.orphans(),
                outcome.equivalentSets(),
                outcome.commitTime(),
                outcome.stampCoordinateText(),
                outcome.logicCoordinateText(),
                outcome.editCoordinateText(),
                outcome.durationMs());
    }

    // --- SearchService contract ---

    @Override
    public void index(Object object) {
        LOG.debug("GrpcSearchService.index() called — no-op in gRPC mode");
    }

    @Override
    public void commit() throws IOException {
        LOG.debug("GrpcSearchService.commit() called — no-op in gRPC mode");
    }

    /**
     * Satisfies the {@link SearchService} contract. NIDs are 0 since the local entity
     * store is ephemeral; callers that need rich display should use {@link #searchGrouped}
     * or {@link #searchFlat} directly.
     */
    @Override
    public PrimitiveDataSearchResult[] search(String query, int maxResultSize) {
        List<SemanticResult> flat = searchFlat(query, maxResultSize, SortOption.SEMANTIC);
        return flat.stream()
                .map(r -> new PrimitiveDataSearchResult(0, 0, r.score(), r.highlightedText()))
                .toArray(PrimitiveDataSearchResult[]::new);
    }

    @Override
    public String highlight(String query, String text) {
        LOG.debug("GrpcSearchService.highlight() called — returning text unchanged in gRPC mode");
        return text;
    }

    @Override
    public CompletableFuture<Void> recreateIndex() {
        LOG.debug("GrpcSearchService.recreateIndex() called — no-op in gRPC mode");
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public String name() {
        return "GrpcSearchService";
    }

    private static SearchSortOption toProtoSort(SortOption sortOption) {
        return switch (sortOption) {
            case TOP_COMPONENT -> SearchSortOption.TOP_COMPONENT;
            case TOP_COMPONENT_ALPHA -> SearchSortOption.TOP_COMPONENT_ALPHA;
            case SEMANTIC -> SearchSortOption.SEMANTIC;
            case SEMANTIC_ALPHA -> SearchSortOption.SEMANTIC_ALPHA;
        };
    }

    /**
     * Controller registering this service as the JVM's search engine when Komet is backed by a
     * remote gRPC datastore.
     *
     * <p>This controller and {@code SearchProvider.Controller} (local Lucene) are the two members
     * of {@link ServiceExclusionGroup#SEARCH_ENGINE}, so exactly one of them activates. Selecting
     * this one keeps the Lucene indexer from starting, which is what stops an empty index
     * directory being created for a store that is never queried locally.
     *
     * <p>Selection is by name, via the lifecycle manager's
     * {@code service.lifecycle.group.SEARCH_ENGINE} property, set by komet-desktop when the user
     * picks the gRPC datastore. The name the manager matches is {@code GrpcSearchService.Controller}
     * — {@code OuterClass.InnerClass}, not the simple class name.
     *
     * <p>This controller deliberately owns no connection lifecycle. The channel is created and
     * closed by {@code GrpcPrimitiveDataService.Controller}, which runs in
     * {@link ServiceLifecyclePhase#DATA_STORAGE} (200) — before {@link ServiceLifecyclePhase#INDEXING}
     * (400) — so the singleton is always initialized by the time {@link #createProvider()} runs.
     */
    public static class Controller extends ProviderController<GrpcSearchService> {

        /** Creates the controller. Invoked by {@code ServiceLoader} during service discovery. */
        public Controller() {}

        @Override
        protected GrpcSearchService createProvider() {
            // Initialized during DATA_STORAGE by GrpcPrimitiveDataService.Controller.startProvider().
            // If that did not happen, this controller was selected without the gRPC datastore being
            // active; get() throws with a message naming the missing property rather than yielding a
            // half-built service.
            return GrpcSearchService.get();
        }

        @Override
        protected void startProvider(GrpcSearchService provider) {
            // The gRPC channel is opened by GrpcPrimitiveDataService.Controller, in DATA_STORAGE. The
            // well-known concepts are fetched here instead: this phase is the first after the entity
            // service starts, and what the server sends cannot be read without it.
            GrpcPrimitiveDataService.Controller.prefetchBootstrapConcepts();
        }

        @Override
        protected void stopProvider(GrpcSearchService provider) {
            // No-op: the channel is closed by GrpcPrimitiveDataService.Controller.stopProvider().
            // Closing it here would tear down the transport the datastore is still using.
        }

        @Override
        protected String getProviderName() {
            return "GrpcSearchService";
        }

        @Override
        public ImmutableList<Class<?>> serviceClasses() {
            return Lists.immutable.of(SearchService.class, RemoteConceptSearchService.class,
                    RemoteReasonerService.class);
        }

        @Override
        public ServiceLifecyclePhase getLifecyclePhase() {
            return ServiceLifecyclePhase.INDEXING;
        }

        @Override
        public Optional<ServiceExclusionGroup> getMutualExclusionGroup() {
            return Optional.of(ServiceExclusionGroup.SEARCH_ENGINE);
        }

        @Override
        public int getSubPriority() {
            // Deliberately weaker than SearchProvider.Controller's 10.
            //
            // effectivePriority is phase.getBaseValue() + subPriority, so matching 10 would tie
            // both controllers at INDEXING(400) + 10 = 410. When no selection is specified the
            // lifecycle manager breaks ties with min() over that value, which on a tie resolves
            // by discovery-map iteration order — i.e. arbitrarily. This controller would then be
            // picked in a purely local session and fail in createProvider(), because nothing
            // initialized the gRPC client.
            //
            // Losing the default keeps local Lucene the safe fallback for any launcher that does
            // not set service.lifecycle.group.SEARCH_ENGINE. This controller is selected by name,
            // never by priority.
            return 60;
        }
    }
}
