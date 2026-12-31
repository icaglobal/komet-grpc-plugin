package dev.ikm.tinkar.provider.grpc;

import dev.ikm.tinkar.common.id.PublicId;
import dev.ikm.tinkar.common.id.PublicIds;
import dev.ikm.tinkar.entity.ConceptRecord;
import dev.ikm.tinkar.entity.ConceptVersionRecord;
import dev.ikm.tinkar.entity.Entity;
import dev.ikm.tinkar.entity.EntityService;
import dev.ikm.tinkar.entity.FieldDefinitionRecord;
import dev.ikm.tinkar.entity.PatternRecord;
import dev.ikm.tinkar.entity.PatternVersionRecord;
import dev.ikm.tinkar.entity.RecordListBuilder;
import dev.ikm.tinkar.entity.SemanticRecord;
import dev.ikm.tinkar.entity.SemanticVersionRecord;
import dev.ikm.tinkar.entity.StampRecord;
import dev.ikm.tinkar.entity.StampVersionRecord;
import dev.ikm.tinkar.entity.changeset.SchemaIds;
import dev.ikm.tinkar.entity.transform.EntityToTinkarSchemaTransformer;
import dev.ikm.tinkar.schema.TinkarMsg;
import dev.ikm.tinkar.service.proto.CommitEntitiesRequest;
import dev.ikm.tinkar.service.proto.CommitEntitiesResponse;
import dev.ikm.tinkar.service.proto.HealthCheckRequest;
import dev.ikm.tinkar.service.proto.HealthCheckResponse;
import dev.ikm.tinkar.service.proto.HealthCheckResponse.ServingStatus;
import dev.ikm.tinkar.service.proto.HealthGrpc;
import dev.ikm.tinkar.service.proto.IkeAdminGrpc;
import dev.ikm.tinkar.service.proto.IkeGraphRAGGrpc;
import dev.ikm.tinkar.service.proto.IkeKnowledgeGraphGrpc;
import dev.ikm.tinkar.service.proto.KnowledgeGraphConceptRequest;
import dev.ikm.tinkar.service.proto.ListPatternMembersRequest;
import dev.ikm.tinkar.service.proto.ListPatternMembersResponse;
import dev.ikm.tinkar.service.proto.ListPatternsRequest;
import dev.ikm.tinkar.service.proto.ListPatternsResponse;
import dev.ikm.tinkar.service.proto.RunReasonerEvent;
import dev.ikm.tinkar.service.proto.RunReasonerRequest;
import dev.ikm.tinkar.service.proto.RunReasonerResult;
import dev.ikm.tinkar.service.proto.TinkarConceptEntityResponse;
import dev.ikm.tinkar.service.proto.TinkarConceptSearchWithSortRequest;
import dev.ikm.tinkar.service.proto.TinkarConceptSearchWithSortResponse;
import dev.ikm.tinkar.terms.KernelPattern;
import dev.ikm.tinkar.terms.PatternFacade;
import dev.ikm.tinkar.terms.State;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A gRPC server on a free loopback port that the provider under test connects to, answering from
 * the entities a test gives it and failing the calls a test tells it to. List it before
 * {@code @WithKeyValueProvider}, so that it is up when the provider starts.
 */
class LocalServer implements BeforeAllCallback {

    /** Failures to answer with, by component, one per call until used up. */
    static final Map<UUID, List<Status>> FAILURES = new ConcurrentHashMap<>();
    /** Every call fails with this while set. */
    static volatile Status everyCallFails;
    /** What the health check answers, when calls do not fail. */
    static volatile ServingStatus health = ServingStatus.SERVING;
    static final AtomicInteger HEALTH_CHECKS = new AtomicInteger();
    /** Calls received for a component: its own, and for its members of a pattern. */
    static final Map<UUID, AtomicInteger> CALLS = new ConcurrentHashMap<>();
    static final List<String> COMMITS = new CopyOnWriteArrayList<>();
    /** The entities of the commits received, in order. */
    static final List<TinkarMsg> COMMITTED = new CopyOnWriteArrayList<>();
    /** What the server says is wrong with every commit, or null to accept them. */
    static volatile String commitRejection;
    /** The commits {@link #commitRejection} is about: all of them, unless a test says otherwise. */
    static volatile Predicate<CommitEntitiesRequest> rejects = _ -> true;
    /** Whether commits are saved without their answer arriving. */
    static volatile boolean commitAnswersAreLost;
    /** The entities of the commits accepted, in order. */
    static final List<CommitEntitiesRequest> SAVED = new CopyOnWriteArrayList<>();
    static volatile RunReasonerResult reasonerResult;
    /** What a search answers, or null to have no search service. */
    static volatile TinkarConceptSearchWithSortResponse searchReply;

    private static final Map<UUID, List<TinkarMsg>> ENTITIES = new ConcurrentHashMap<>();
    private static final Map<List<UUID>, Member> MEMBERS = new ConcurrentHashMap<>();
    private static final List<TinkarMsg> PATTERNS = new CopyOnWriteArrayList<>();

    private record Member(UUID id, List<TinkarMsg> entities) {}

    @Override
    public void beforeAll(ExtensionContext context) throws IOException {
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress("localhost", 0))
                .addService(new Graph())
                .addService(new Search())
                .addService(new Admin())
                .addService(new Health())
                .build()
                .start();
        System.setProperty("komet.grpc.host", "localhost");
        System.setProperty("komet.grpc.port", String.valueOf(server.getPort()));
        System.setProperty("service.lifecycle.group.SEARCH_ENGINE", "GrpcSearchService.Controller");
    }

    static int callsFor(PublicId component) {
        return CALLS.getOrDefault(uuid(component), new AtomicInteger()).get();
    }

    static void failNext(PublicId component, Status... failures) {
        FAILURES.put(uuid(component), new CopyOnWriteArrayList<>(failures));
    }

    /** Makes a component's reply these entities. */
    static void serve(PublicId component, Entity<?>... entities) {
        ENTITIES.put(uuid(component), messages(entities));
    }

    /** Makes a component's one member of a pattern this one. */
    static void serveMember(PatternFacade pattern, SemanticRecord member, StampRecord stamp) {
        MEMBERS.put(List.of(uuid(pattern.publicId()), uuid(dev.ikm.tinkar.common.service.PrimitiveData.publicId(member.referencedComponentNid()))),
                new Member(uuid(member.publicId()), messages(stamp, member)));
    }

    /** Lists the kernel patterns a test uses as the server's own. */
    static void listPatterns(StampRecord stamp, KernelPattern... patterns) {
        PATTERNS.clear();
        PATTERNS.addAll(messages(stamp));
        for (KernelPattern pattern : patterns) {
            PATTERNS.addAll(messages(pattern(pattern.publicId(), stamp)));
        }
    }

    private static List<TinkarMsg> messages(Entity<?>... entities) {
        List<TinkarMsg> messages = new ArrayList<>();
        for (Entity<?> entity : entities) {
            messages.add(EntityToTinkarSchemaTransformer.getInstance().transform(entity));
        }
        return messages;
    }

    private static UUID uuid(PublicId id) {
        return id.asUuidArray()[0];
    }

    private static UUID uuid(dev.ikm.tinkar.schema.PublicId id) {
        return SchemaIds.uuids(id)[0];
    }

    /** The status to fail this call with, or null to answer it. */
    private static Status failureFor(UUID component) {
        CALLS.computeIfAbsent(component, _ -> new AtomicInteger()).incrementAndGet();
        if (everyCallFails != null) {
            return everyCallFails;
        }
        List<Status> failures = FAILURES.get(component);
        return failures == null || failures.isEmpty() ? null : failures.removeFirst();
    }

    private static final class Graph extends IkeKnowledgeGraphGrpc.IkeKnowledgeGraphImplBase {
        @Override
        public void getEntityByPublicId(KnowledgeGraphConceptRequest request,
                                        StreamObserver<TinkarConceptEntityResponse> reply) {
            UUID component = uuid(request.getPublicId());
            Status failure = failureFor(component);
            if (failure != null) {
                reply.onError(failure.asRuntimeException());
                return;
            }
            List<TinkarMsg> entities = ENTITIES.getOrDefault(component, List.of());
            reply.onNext(TinkarConceptEntityResponse.newBuilder()
                    .setSuccess(!entities.isEmpty()).addAllEntities(entities).build());
            reply.onCompleted();
        }

        @Override
        public void loadConceptEntityGraph(KnowledgeGraphConceptRequest request,
                                           StreamObserver<TinkarConceptEntityResponse> reply) {
            if (everyCallFails != null) {
                reply.onError(everyCallFails.asRuntimeException());
                return;
            }
            UUID component = uuid(request.getPublicId());
            List<TinkarMsg> entities = new ArrayList<>(ENTITIES.getOrDefault(component, List.of()));
            MEMBERS.forEach((patternAndComponent, member) -> {
                if (patternAndComponent.getLast().equals(component)) {
                    entities.addAll(member.entities());
                }
            });
            reply.onNext(TinkarConceptEntityResponse.newBuilder()
                    .setSuccess(!entities.isEmpty()).addAllEntities(entities).build());
            reply.onCompleted();
        }

        @Override
        public void listPatterns(ListPatternsRequest request, StreamObserver<ListPatternsResponse> reply) {
            if (everyCallFails != null) {
                reply.onError(everyCallFails.asRuntimeException());
                return;
            }
            reply.onNext(ListPatternsResponse.newBuilder().setSuccess(true).addAllEntities(PATTERNS).build());
            reply.onCompleted();
        }

        @Override
        public void listPatternMembers(ListPatternMembersRequest request,
                                       StreamObserver<ListPatternMembersResponse> reply) {
            UUID component = uuid(request.getReferencedComponentId());
            Status failure = failureFor(component);
            if (failure != null) {
                reply.onError(failure.asRuntimeException());
                return;
            }
            ListPatternMembersResponse.Builder response = ListPatternMembersResponse.newBuilder().setSuccess(true);
            Member member = MEMBERS.get(List.of(uuid(request.getPatternId()), component));
            if (member != null) {
                response.setTotalCount(1).addMemberIds(SchemaIds.toSchema(member.id())).addAllEntities(member.entities());
            }
            reply.onNext(response.build());
            reply.onCompleted();
        }

        @Override
        public void commitEntities(CommitEntitiesRequest request, StreamObserver<CommitEntitiesResponse> reply) {
            COMMITS.add(request.getTransactionName());
            COMMITTED.addAll(request.getEntitiesList());
            if (everyCallFails != null) {
                reply.onError(everyCallFails.asRuntimeException());
                return;
            }
            boolean rejected = commitRejection != null && rejects.test(request);
            if (!rejected) {
                SAVED.add(request);
            }
            if (commitAnswersAreLost) {
                reply.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            CommitEntitiesResponse.Builder response = CommitEntitiesResponse.newBuilder().setSuccess(!rejected);
            if (rejected) {
                response.setErrorMessage(commitRejection);
            }
            reply.onNext(response.build());
            reply.onCompleted();
        }
    }

    private static final class Search extends IkeGraphRAGGrpc.IkeGraphRAGImplBase {
        @Override
        public void conceptSearchWithSort(TinkarConceptSearchWithSortRequest request,
                                          StreamObserver<TinkarConceptSearchWithSortResponse> reply) {
            if (everyCallFails != null) {
                reply.onError(everyCallFails.asRuntimeException());
            } else if (searchReply == null) {
                super.conceptSearchWithSort(request, reply);
            } else {
                reply.onNext(searchReply);
                reply.onCompleted();
            }
        }
    }

    private static final class Health extends HealthGrpc.HealthImplBase {
        @Override
        public void check(HealthCheckRequest request, StreamObserver<HealthCheckResponse> reply) {
            HEALTH_CHECKS.incrementAndGet();
            if (everyCallFails != null) {
                reply.onError(everyCallFails.asRuntimeException());
                return;
            }
            reply.onNext(HealthCheckResponse.newBuilder().setStatus(health).build());
            reply.onCompleted();
        }
    }

    private static final class Admin extends IkeAdminGrpc.IkeAdminImplBase {
        @Override
        public void runReasoner(RunReasonerRequest request, StreamObserver<RunReasonerEvent> reply) {
            reply.onNext(RunReasonerEvent.newBuilder().setResult(reasonerResult).build());
            reply.onCompleted();
        }
    }

    // ---------- entities, made without storing them, as only the server has them ----------

    static StampRecord stamp(long time) {
        UUID uuid = UUID.randomUUID();
        RecordListBuilder<StampVersionRecord> versions = RecordListBuilder.make();
        StampRecord stamp = new StampRecord(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits(),
                LongLists.immutable.empty(), EntityService.get().nidForStamp(PublicIds.of(uuid)), versions);
        long field = EntityService.get().nidForConcept(PublicIds.of(UUID.randomUUID()));
        versions.add(new StampVersionRecord(stamp, State.ACTIVE.nid(), time, field, field, field));
        versions.build();
        return stamp;
    }

    static ConceptRecord concept(PublicId id, StampRecord stamp) {
        UUID uuid = uuid(id);
        RecordListBuilder<ConceptVersionRecord> versions = RecordListBuilder.make();
        ConceptRecord concept = new ConceptRecord(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits(),
                LongLists.immutable.empty(), EntityService.get().nidForConcept(id), versions);
        versions.add(new ConceptVersionRecord(concept, stamp.nid()));
        versions.build();
        return concept;
    }

    static SemanticRecord semantic(PublicId id, PatternFacade pattern, ConceptRecord on, String text, StampRecord... stamps) {
        return semantic(id, pattern, on.nid(), text, stamps);
    }

    static SemanticRecord semantic(PublicId id, PatternFacade pattern, long on, Object value, StampRecord... stamps) {
        UUID uuid = uuid(id);
        RecordListBuilder<SemanticVersionRecord> versions = RecordListBuilder.make();
        SemanticRecord semantic = new SemanticRecord(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits(),
                LongLists.immutable.empty(), EntityService.get().nidForSemantic(pattern.publicId(), id),
                pattern.nid(), on, versions);
        for (StampRecord stamp : stamps) {
            versions.add(new SemanticVersionRecord(semantic, stamp.nid(), Lists.immutable.of(value)));
        }
        versions.build();
        return semantic;
    }

    private static PatternRecord pattern(PublicId id, StampRecord stamp) {
        UUID uuid = uuid(id);
        long nid = EntityService.get().nidForPattern(id);
        RecordListBuilder<PatternVersionRecord> versions = RecordListBuilder.make();
        PatternRecord pattern = new PatternRecord(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits(),
                LongLists.immutable.empty(), nid, versions);
        long meaning = EntityService.get().nidForConcept(PublicIds.of(UUID.randomUUID()));
        versions.add(new PatternVersionRecord(pattern, stamp.nid(), meaning, meaning, Lists.immutable.of(
                new FieldDefinitionRecord(meaning, meaning, meaning, stamp.nid(), nid, 0))));
        versions.build();
        return pattern;
    }
}
