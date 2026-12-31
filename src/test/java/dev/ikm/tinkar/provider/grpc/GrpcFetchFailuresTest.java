package dev.ikm.tinkar.provider.grpc;

import dev.ikm.tinkar.common.alert.AlertCategory;
import dev.ikm.tinkar.common.alert.AlertObject;
import dev.ikm.tinkar.common.alert.AlertStreams;
import dev.ikm.tinkar.common.id.Nid;
import dev.ikm.tinkar.common.id.PublicId;
import dev.ikm.tinkar.common.id.PublicIds;
import dev.ikm.tinkar.common.service.RemoteConceptSearchService.SortOption;
import dev.ikm.tinkar.common.util.broadcast.CommitBroadcaster;
import dev.ikm.tinkar.common.util.broadcast.Subscriber;
import dev.ikm.tinkar.entity.ConceptRecord;
import dev.ikm.tinkar.entity.EntityHandle;
import dev.ikm.tinkar.entity.EntityService;
import dev.ikm.tinkar.entity.SemanticRecord;
import dev.ikm.tinkar.entity.StampRecord;
import dev.ikm.tinkar.entity.changeset.ChangeSetFormat;
import dev.ikm.tinkar.entity.changeset.ComponentTable;
import dev.ikm.tinkar.entity.changeset.SchemaIds;
import dev.ikm.tinkar.entity.transform.EntityToTinkarSchemaTransformer;
import dev.ikm.tinkar.common.flow.FlowSubscriber;
import dev.ikm.tinkar.fixtures.WithKeyValueProvider;
import dev.ikm.tinkar.service.proto.HealthCheckResponse.ServingStatus;
import dev.ikm.tinkar.service.proto.RunReasonerResult;
import dev.ikm.tinkar.service.proto.TinkarConceptSearchWithSortResponse;
import dev.ikm.tinkar.terms.KernelConcept;
import dev.ikm.tinkar.terms.KernelPattern;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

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
        LocalServer.commitRejection = null;
        LocalServer.searchReply = null;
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
        return membersOf(concept.nid(), pattern);
    }

    private List<Long> membersOf(long component, KernelPattern pattern) {
        List<Long> members = new ArrayList<>();
        store.forEachSemanticNidForComponentOfPattern(component, pattern.nid(), members::add);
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
        // A server with no search service has answered; an unreachable one has not.
        assertInstanceOf(UncheckedIOException.class,
                GrpcSearchClient.forCallers(Status.UNAVAILABLE.asRuntimeException()));
        assertThrows(IllegalStateException.class,
                () -> GrpcSearchService.get().searchGrouped("lung", 10, SortOption.TOP_COMPONENT));
    }

    @Test
    void aSearchTheServerAnswersWithAnError_fails_ratherThanFindingNothing() {
        LocalServer.searchReply = TinkarConceptSearchWithSortResponse.newBuilder()
                .setSuccess(false).setErrorMessage("the index is closed").build();

        List<Executable> searches = List.of(
                () -> GrpcSearchService.get().searchGrouped("lung", 10, SortOption.TOP_COMPONENT),
                () -> GrpcSearchService.get().searchFlat("lung", 10, SortOption.SEMANTIC),
                () -> GrpcSearchService.get().search("lung", 10),
                () -> store.search("lung", 10));
        for (Executable search : searches) {
            assertEquals("the index is closed",
                    assertThrows(IllegalStateException.class, search).getMessage());
        }
    }

    @Test
    void whatAnOlderServerSaysOfItsOwnDisk_isNotShownToTheUser() {
        String raw = "read past EOF: MemorySegmentIndexInput(path=\"/srv/data/lucene/_3.fdt\")";
        LocalServer.searchReply = TinkarConceptSearchWithSortResponse.newBuilder()
                .setSuccess(false).setErrorMessage(raw).build();
        assertEquals("The IKE Service had a problem.", assertThrows(IllegalStateException.class,
                () -> GrpcSearchService.get().searchFlat("lung", 10, SortOption.SEMANTIC)).getMessage());

        ConceptRecord concept = heldConcept(LocalServer.concept(newId(), first));
        LocalServer.commitRejection = raw;
        String told = alertsDuring(() -> forward("Edit lung", concept)).getFirst().getAlertDescription();
        assertEquals("The IKE Service had a problem\n\n“Edit lung”: They will be lost if Komet closes before they are published.", told);
    }

    @Test
    void aSearchThatFindsNothing_isNotAFailure() {
        LocalServer.searchReply = TinkarConceptSearchWithSortResponse.newBuilder().setSuccess(true).build();

        assertEquals(List.of(), GrpcSearchService.get().searchGrouped("lung", 10, SortOption.TOP_COMPONENT));
        assertEquals(List.of(), GrpcSearchService.get().searchFlat("lung", 10, SortOption.SEMANTIC));
        assertEquals(0, store.search("lung", 10).length);
    }

    @Test
    void aSearchOfTheStoreTheServerDoesNotAnswer_failsInAWayKometCanTell() {
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        assertThrows(UncheckedIOException.class, () -> store.search("lung", 10));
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

    /** An imported change set of an earlier format: records alone. */
    private static File changeSetOfRecords(Path folder, SemanticRecord... semantics) throws IOException {
        File file = folder.resolve("records-ike-cs.zip").toFile();
        try (ZipOutputStream zip = new ZipOutputStream(new FileOutputStream(file))) {
            zip.putNextEntry(new ZipEntry("Entities"));
            for (SemanticRecord semantic : semantics) {
                EntityToTinkarSchemaTransformer.getInstance().transform(semantic).writeDelimitedTo(zip);
            }
            zip.closeEntry();
        }
        return file;
    }

    /** An imported change set of format 3, as far as the table that names its components. */
    private static File changeSetWithTable(Path folder, SemanticRecord semantic, ConceptRecord on) throws IOException {
        File file = folder.resolve("table-ike-cs.zip").toFile();
        try (ZipOutputStream zip = new ZipOutputStream(new FileOutputStream(file))) {
            zip.putNextEntry(new ZipEntry(ChangeSetFormat.COMPONENT_TABLE));
            ComponentTable.Writer carried = new ComponentTable.Writer(zip);
            carried.add(1, semantic.publicId(), false);
            carried.flush();
            zip.closeEntry();
            zip.putNextEntry(new ZipEntry(ChangeSetFormat.REFERENCE_TABLE));
            ComponentTable.Writer referenced = new ComponentTable.Writer(zip);
            referenced.add(1, on.publicId(), true);
            referenced.flush();
            zip.closeEntry();
        }
        return file;
    }

    @Test
    void afterAnImport_newSemanticsOfAConceptAlreadyHeldAreFound(@TempDir Path folder) throws IOException {
        for (boolean withTable : new boolean[]{false, true}) {
            ConceptRecord concept = servedConcept();
            assertNotNull(store.getBytes(concept.nid()));
            assertEquals(List.of(), membersOf(concept, AXIOMS), "it has none before the import");
            assertEquals(List.of(), membersOf(concept, NAVIGATION));

            SemanticRecord axioms = LocalServer.semantic(newId(), AXIOMS, concept, "axioms", later);
            LocalServer.serveMember(AXIOMS, axioms, later);
            SemanticRecord navigation = LocalServer.semantic(newId(), NAVIGATION, concept, "parents", later);
            LocalServer.serve(concept.publicId(), first, later, concept, navigation);
            GrpcChangesetClient.refreshLocalCopies(withTable ? changeSetWithTable(folder, axioms, concept)
                    : changeSetOfRecords(folder, axioms, navigation));

            assertEquals(List.of(axioms.nid()), membersOf(concept, AXIOMS), "with a table: " + withTable);
            assertEquals(List.of(navigation.nid()), membersOf(concept, NAVIGATION), "with a table: " + withTable);
        }
    }

    @Test
    void afterAnImport_aSecondSemanticOfAPatternIsFound(@TempDir Path folder) throws IOException {
        ConceptRecord concept = servedConcept();
        assertNotNull(store.getBytes(concept.nid()));
        SemanticRecord held = LocalServer.semantic(newId(), AXIOMS, concept, "held", first);
        LocalServer.serveMember(AXIOMS, held, first);
        assertEquals(List.of(held.nid()), membersOf(concept, AXIOMS));

        SemanticRecord imported = LocalServer.semantic(newId(), AXIOMS, concept, "imported", later);
        LocalServer.serveMember(AXIOMS, imported, later);
        GrpcChangesetClient.refreshLocalCopies(changeSetOfRecords(folder, imported));

        assertEquals(Set.of(held.nid(), imported.nid()), Set.copyOf(membersOf(concept, AXIOMS)));
        int calls = LocalServer.callsFor(concept.publicId());
        membersOf(concept, AXIOMS);
        assertEquals(calls, LocalServer.callsFor(concept.publicId()), "asked once, not at every look");
    }

    @Test
    void afterAnImport_aNewSemanticOfADescriptionIsFound(@TempDir Path folder) throws IOException {
        ConceptRecord concept = LocalServer.concept(newId(), first);
        SemanticRecord description = LocalServer.semantic(newId(), NAVIGATION, concept, "name", first);
        LocalServer.serve(concept.publicId(), first, concept, description);
        store.refreshFromServer(List.of(List.of(concept.publicId().asUuidArray())));
        assertNotNull(store.getBytes(concept.nid()));
        assertEquals(List.of(), membersOf(description.nid(), AXIOMS));

        SemanticRecord comment = LocalServer.semantic(newId(), AXIOMS, description.nid(), "comment", later);
        LocalServer.serveMember(AXIOMS, comment, later);
        GrpcChangesetClient.refreshLocalCopies(changeSetOfRecords(folder, comment));

        assertEquals(List.of(comment.nid()), membersOf(description.nid(), AXIOMS));
    }

    @Test
    void afterAnImport_anOpenConceptHasItsNewSemantics_andViewsAreTold(@TempDir Path folder) throws Exception {
        ConceptRecord concept = servedConcept();
        GrpcSearchService.get().loadConceptWithSemantics(concept.publicId().asUuidList().castToList());
        CountDownLatch told = new CountDownLatch(1);
        FlowSubscriber<Long> view = new FlowSubscriber<>(nid -> {
            if (Nid.isNone(nid)) {
                told.countDown();
            }
        });
        EntityService.get().addSubscriberWithWeakReference(view);

        SemanticRecord axioms = LocalServer.semantic(newId(), AXIOMS, concept, "axioms", later);
        LocalServer.serveMember(AXIOMS, axioms, later);
        GrpcChangesetClient.refreshLocalCopies(changeSetOfRecords(folder, axioms));

        List<Long> all = new ArrayList<>();
        store.forEachSemanticNidForComponent(concept.nid(), all::add);
        assertEquals(List.of(axioms.nid()), all, "found without naming its pattern");
        assertTrue(told.await(5, TimeUnit.SECONDS));
        EntityService.get().removeSubscriber(view);
    }

    @Test
    void theDialectsSentWithAName_areFoundWithoutAskingForThem() {
        KernelPattern dialectPattern = KernelPattern.US_DIALECT_PATTERN;
        LocalServer.listPatterns(first, NAVIGATION, AXIOMS, KernelPattern.DESCRIPTION_PATTERN, dialectPattern);
        store.refreshFromServer(List.of());
        ConceptRecord concept = LocalServer.concept(newId(), first);
        SemanticRecord name = LocalServer.semantic(newId(), KernelPattern.DESCRIPTION_PATTERN, concept, "name", first);
        SemanticRecord dialect = LocalServer.semantic(newId(), dialectPattern, name.nid(), "preferred", first);
        SemanticRecord unsent = LocalServer.semantic(newId(), KernelPattern.DESCRIPTION_PATTERN, concept, "other name", first);
        LocalServer.serve(concept.publicId(), first, concept, name, dialect, unsent);
        // Making those looked the concept up before the server had it: forget that it was not found.
        store.refreshFromServer(List.of(List.of(concept.publicId().asUuidArray())));
        assertNotNull(store.getBytes(concept.nid()));
        int calls = LocalServer.callsFor(name.publicId()) + LocalServer.callsFor(unsent.publicId());

        assertEquals(Set.of(name.nid(), unsent.nid()), Set.copyOf(membersOf(concept, KernelPattern.DESCRIPTION_PATTERN)));
        assertEquals(List.of(dialect.nid()), membersOf(name.nid(), dialectPattern));
        // As from a server that does not send them.
        assertEquals(List.of(), membersOf(unsent.nid(), dialectPattern));
        assertEquals(calls, LocalServer.callsFor(name.publicId()) + LocalServer.callsFor(unsent.publicId()), "not asked for");
    }

    @Test
    void aNarrationStaysInTheSession() {
        ConceptRecord concept = heldConcept(LocalServer.concept(newId(), first));
        forward("komet-narrator", concept);
        forward("an edit", concept);
        assertEquals(List.of("an edit"), LocalServer.COMMITS);
    }

    @Test
    void aCommitTheServerRejects_isReportedToTheUser() {
        ConceptRecord concept = heldConcept(LocalServer.concept(newId(), first));
        LocalServer.commitRejection = "the store is read-only";

        List<AlertObject> alerts = alertsDuring(() -> {
            forward("Edit lung", concept);
            forward("Edit heart", concept);
        });

        assertEquals(List.of("Changes not saved", "Changes not saved"), alerts.stream().map(AlertObject::getAlertTitle).toList());
        assertEquals("The IKE Service rejected them"
                + "\n\n“Edit lung”: the store is read-only\nThey will be lost when Komet closes.", alerts.getFirst().getAlertDescription());
        assertTrue(alerts.get(1).getAlertDescription().contains("“Edit heart”"));
        assertShown(alerts);
    }

    @Test
    void commitsTheServerDoesNotAnswer_areEachReported_andASavedOneIsNot() {
        ConceptRecord concept = heldConcept(LocalServer.concept(newId(), first));
        LocalServer.everyCallFails = Status.UNAVAILABLE;

        List<AlertObject> alerts = alertsDuring(() -> {
            forward("Edit lung", concept);
            forward("Edit heart", concept);
        });
        assertEquals(List.of("“Edit lung”", "“Edit heart”"), alerts.stream()
                .map(alert -> alert.getAlertDescription().split("\n\n")[1].split(":")[0]).toList());
        assertEquals("Changes not saved", alerts.getFirst().getAlertTitle());
        assertEquals("Unable to reach the IKE Service",
                alerts.getFirst().getAlertDescription().split("\n\n")[0]);
        assertShown(alerts);

        LocalServer.everyCallFails = null;
        assertEquals(List.of(), alertsDuring(() -> forward("Edit lung again", concept)), "a saved commit is not reported");
    }

    /** Komet shows a commit warning in the journal, and an advisory nowhere but in its list. */
    private static void assertShown(List<AlertObject> alerts) {
        for (AlertObject alert : alerts) {
            assertFalse(alert.isAdvisory());
            assertEquals(AlertCategory.COMMIT, alert.getAlertCategory());
        }
    }

    /** What the user is told while the work runs. */
    private static List<AlertObject> alertsDuring(Runnable work) {
        List<AlertObject> alerts = new ArrayList<>();
        Subscriber<AlertObject> subscriber = alerts::add;
        AlertStreams.getRoot().addSubscriberWithWeakReference(subscriber);
        try {
            work.run();
        } finally {
            AlertStreams.getRoot().removeSubscriber(subscriber);
        }
        return alerts;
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
