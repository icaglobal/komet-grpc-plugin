package dev.ikm.tinkar.provider.grpc;

import dev.ikm.tinkar.common.id.Nid;
import dev.ikm.tinkar.common.id.PublicId;
import dev.ikm.tinkar.common.id.PublicIds;
import dev.ikm.tinkar.common.service.RemoteConceptSearchService.SortOption;
import dev.ikm.tinkar.common.util.broadcast.CommitBroadcaster;
import dev.ikm.tinkar.entity.ConceptRecord;
import dev.ikm.tinkar.entity.EntityHandle;
import dev.ikm.tinkar.entity.EntityService;
import dev.ikm.tinkar.entity.SemanticRecord;
import dev.ikm.tinkar.entity.StampRecord;
import dev.ikm.tinkar.entity.changeset.SchemaIds;
import dev.ikm.tinkar.common.flow.FlowSubscriber;
import dev.ikm.tinkar.fixtures.WithKeyValueProvider;
import dev.ikm.tinkar.service.proto.HealthCheckResponse.ServingStatus;
import dev.ikm.tinkar.service.proto.RunReasonerResult;
import dev.ikm.tinkar.terms.KernelConcept;
import dev.ikm.tinkar.terms.KernelPattern;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the store does when the server cannot give it something, and after the server changed what it
 * already gave. The provider runs as in Komet, against {@link LocalServer} on a loopback port.
 */
@ExtendWith(LocalServer.class)
@WithKeyValueProvider(controllerClass = GrpcPrimitiveDataService.Controller.class)
class GrpcFetchFailuresTest {

    private static final KernelPattern NAVIGATION = KernelPattern.INFERRED_NAVIGATION_PATTERN;
    private static final KernelPattern AXIOMS = KernelPattern.EL_PLUS_PLUS_INFERRED_AXIOMS_PATTERN;

    private final GrpcPrimitiveDataService store = GrpcPrimitiveDataService.provider();
    private StampRecord first;
    private StampRecord later;

    @BeforeEach
    void serverAnswers() {
        LocalServer.everyCallFails = null;
        LocalServer.health = ServingStatus.SERVING;
        LocalServer.COMMITS.clear();
        GrpcSearchClient.get().serverAnswered();
        first = LocalServer.stamp(1_767_225_600_777L);
        later = LocalServer.stamp(1_767_225_700_777L);
        LocalServer.listPatterns(first, NAVIGATION, AXIOMS);
        store.refreshFromServer(List.of());
    }

    private static PublicId newId() {
        return PublicIds.of(UUID.randomUUID());
    }

    private ConceptRecord servedConcept() {
        ConceptRecord concept = LocalServer.concept(newId(), first);
        LocalServer.serve(concept.publicId(), first, concept);
        return concept;
    }

    private List<Long> membersOf(ConceptRecord concept, KernelPattern pattern) {
        List<Long> members = new ArrayList<>();
        store.forEachSemanticNidForComponentOfPattern(concept.nid(), pattern.nid(), members::add);
        return members;
    }

    private static int versions(long nid) {
        return EntityHandle.get(nid).expectEntity().versions().size();
    }

    @Test
    void aFailureThatWouldRepeat_isNotAskedForAgain_untilTheServerMayHaveChangedIt() {
        ConceptRecord concept = servedConcept();
        LocalServer.failNext(concept.publicId(), Status.RESOURCE_EXHAUSTED);

        assertNull(store.getBytes(concept.nid()));
        assertNull(store.getBytes(concept.nid()));
        assertNull(store.getBytes(concept.nid()));
        assertEquals(1, LocalServer.callsFor(concept.publicId()));

        store.refreshFromServer(List.of(List.of(concept.publicId().asUuidArray())));
        assertNotNull(store.getBytes(concept.nid()));
    }

    @Test
    void aFailureThatMayPass_isAskedForAgain() {
        ConceptRecord concept = servedConcept();
        LocalServer.failNext(concept.publicId(), Status.UNAVAILABLE);

        assertNull(store.getBytes(concept.nid()));
        assertNotNull(store.getBytes(concept.nid()));
    }

    @Test
    void axiomsNotGivenBecauseTheCallFailed_areFoundNextTime() {
        ConceptRecord concept = servedConcept();
        assertNotNull(store.getBytes(concept.nid()));
        SemanticRecord axioms = LocalServer.semantic(newId(), AXIOMS, concept, "axioms", first);
        LocalServer.serveMember(AXIOMS, axioms, first);
        LocalServer.failNext(concept.publicId(), Status.UNAVAILABLE);

        assertEquals(List.of(), membersOf(concept, AXIOMS));
        assertEquals(List.of(axioms.nid()), membersOf(concept, AXIOMS));
    }

    @Test
    void whileTheServerIsAway_readsAreNotSent_butEditsAre_andReadsResumeWhenItIsBack() throws InterruptedException {
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        for (int i = 0; i < ConnectionBreaker.FAILURES_TO_OPEN; i++) {
            assertNull(store.getBytes(servedConcept().nid()));
        }
        assertTrue(GrpcSearchClient.get().serverIsAway());

        ConceptRecord concept = servedConcept();
        assertNull(store.getBytes(concept.nid()));
        assertEquals(0, LocalServer.callsFor(concept.publicId()), "not sent");
        assertTrue(GrpcSearchClient.isAvailable(), "still in gRPC mode, so an edit is not taken as saved");
        forward("an edit", heldConcept(LocalServer.concept(newId(), first)));
        assertEquals(List.of("an edit"), LocalServer.COMMITS);

        LocalServer.everyCallFails = null;
        long deadline = System.nanoTime() + 15_000_000_000L;
        while (GrpcSearchClient.get().serverIsAway() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertFalse(GrpcSearchClient.get().serverIsAway(), "noticed with no call from the store");
        assertNotNull(store.getBytes(concept.nid()));
    }

    @Test
    void aServerThatIsThereButNotServing_isStillAway() throws InterruptedException {
        LocalServer.health = ServingStatus.NOT_SERVING;
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        for (int i = 0; i < ConnectionBreaker.FAILURES_TO_OPEN; i++) {
            store.getBytes(servedConcept().nid());
        }
        LocalServer.everyCallFails = null;
        int before = LocalServer.HEALTH_CHECKS.get();
        awaitTrue(() -> LocalServer.HEALTH_CHECKS.get() >= before + 2);
        assertTrue(GrpcSearchClient.get().serverIsAway(), "it answered, but not that it is serving");

        LocalServer.health = ServingStatus.SERVING;
        awaitTrue(() -> !GrpcSearchClient.get().serverIsAway());
    }

    private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 20_000_000_000L;
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "waited too long");
            Thread.sleep(20);
        }
    }

    @Test
    void whenTheServerIsBack_viewsAreToldToReadAgain() throws InterruptedException {
        CountDownLatch told = new CountDownLatch(1);
        FlowSubscriber<Long> view = new FlowSubscriber<>(nid -> {
            if (Nid.isNone(nid)) {
                told.countDown();
            }
        });
        EntityService.get().addSubscriberWithWeakReference(view);
        ConceptRecord concept = servedConcept();
        LocalServer.failNext(concept.publicId(), Status.UNAVAILABLE);

        assertNull(store.getBytes(concept.nid()));
        assertEquals(1, told.getCount(), "not while it is away");
        assertNotNull(store.getBytes(concept.nid()));
        assertTrue(told.await(5, TimeUnit.SECONDS));
        EntityService.get().removeSubscriber(view);
    }

    @Test
    void aSearchTheServerDoesNotAnswer_failsInAWayKometCanTell() {
        // The fake server has no search service, which is an answer; an unreachable one is not.
        assertInstanceOf(UncheckedIOException.class,
                GrpcSearchClient.forCallers(Status.UNAVAILABLE.asRuntimeException()));
        assertInstanceOf(StatusRuntimeException.class, assertThrows(RuntimeException.class,
                () -> GrpcSearchService.get().searchGrouped("lung", 10, SortOption.TOP_COMPONENT)));
    }

    @Test
    void afterTheReasonerRuns_whatIsHeldShowsItsResults() {
        ConceptRecord concept = LocalServer.concept(newId(), first);
        PublicId navigationId = newId();
        SemanticRecord navigation = LocalServer.semantic(navigationId, NAVIGATION, concept, "parents", first);
        LocalServer.serve(concept.publicId(), first, concept, navigation);
        PublicId axiomsId = newId();
        LocalServer.serveMember(AXIOMS, LocalServer.semantic(axiomsId, AXIOMS, concept, "axioms", first), first);
        // Making those looked the concept up before the server had it: forget that it was not found.
        store.refreshFromServer(List.of(List.of(concept.publicId().asUuidArray())));
        assertNotNull(store.getBytes(concept.nid()));
        long axiomsNid = membersOf(concept, AXIOMS).getFirst();
        // Looked at before the run, when it had no inferred axioms.
        ConceptRecord unclassified = servedConcept();
        assertEquals(List.of(), membersOf(unclassified, AXIOMS));
        ConceptRecord neverHeld = servedConcept();
        assertEquals(1, versions(navigation.nid()));
        assertEquals(1, versions(axiomsNid));

        LocalServer.serve(concept.publicId(), first, later, concept,
                LocalServer.semantic(navigationId, NAVIGATION, concept, "parents", first, later));
        LocalServer.serveMember(AXIOMS, LocalServer.semantic(axiomsId, AXIOMS, concept, "axioms", first, later), later);
        SemanticRecord newAxioms = LocalServer.semantic(newId(), AXIOMS, unclassified, "axioms", later);
        LocalServer.serveMember(AXIOMS, newAxioms, later);
        LocalServer.reasonerResult = RunReasonerResult.newBuilder().setSuccess(true)
                .addConceptsWithNavigationChanges(SchemaIds.toSchema(concept.publicId().asUuidArray()))
                .addConceptsWithNavigationChanges(SchemaIds.toSchema(neverHeld.publicId().asUuidArray()))
                .addConceptsWithInferredChanges(SchemaIds.toSchema(concept.publicId().asUuidArray()))
                .addConceptsWithInferredChanges(SchemaIds.toSchema(unclassified.publicId().asUuidArray()))
                .addConceptsWithInferredChanges(SchemaIds.toSchema(neverHeld.publicId().asUuidArray()))
                .build();
        GrpcSearchService.get().runFullReasoner(null);

        assertEquals(2, versions(navigation.nid()), "navigation");
        assertEquals(2, versions(axiomsNid), "inferred axioms");
        assertEquals(List.of(newAxioms.nid()), membersOf(unclassified, AXIOMS), "axioms it had none of before");
        assertEquals(0, LocalServer.callsFor(neverHeld.publicId()), "what was never looked at is not fetched");
    }

    @Test
    void aNarrationStaysInTheSession() {
        ConceptRecord concept = heldConcept(LocalServer.concept(newId(), first));
        forward("komet-narrator", concept);
        forward("an edit", concept);
        assertEquals(List.of("an edit"), LocalServer.COMMITS);
    }

    @Test
    void theWellKnownConcepts_areAskedForAtStartup() {
        assertTrue(LocalServer.callsFor(KernelConcept.MASTER_PATH.publicId()) > 0);
    }

    /** The concept, stored here as an edit made in this session is. */
    private ConceptRecord heldConcept(ConceptRecord concept) {
        store.merge(first.nid(), Integer.MAX_VALUE, Integer.MAX_VALUE, first.getBytes(), first,
                dev.ikm.tinkar.common.service.DataActivity.SYNCHRONIZABLE_EDIT);
        store.merge(concept.nid(), Integer.MAX_VALUE, Integer.MAX_VALUE, concept.getBytes(), concept,
                dev.ikm.tinkar.common.service.DataActivity.SYNCHRONIZABLE_EDIT);
        return concept;
    }

    /** Commits to the forwarder as the entity layer does. */
    private void forward(String transaction, ConceptRecord concept) {
        GrpcCommitForwarder forwarder = new GrpcCommitForwarder();
        forwarder.startup();
        try {
            CommitBroadcaster.publish(new CommitBroadcaster.CommitNotification(UUID.randomUUID(), transaction,
                    first.lastVersion().time(), new long[]{first.nid()}, new long[]{concept.nid()}, 1));
        } finally {
            forwarder.shutdown();
        }
    }
}
