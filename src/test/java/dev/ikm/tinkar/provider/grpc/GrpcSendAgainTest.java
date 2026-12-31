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

import dev.ikm.tinkar.common.alert.AlertCategory;
import dev.ikm.tinkar.common.alert.AlertObject;
import dev.ikm.tinkar.common.alert.AlertStreams;
import dev.ikm.tinkar.common.alert.AlertType;
import dev.ikm.tinkar.common.id.PublicId;
import dev.ikm.tinkar.common.id.PublicIds;
import dev.ikm.tinkar.common.service.PrimitiveData;
import dev.ikm.tinkar.common.util.broadcast.Subscriber;
import dev.ikm.tinkar.entity.EntityHandle;
import dev.ikm.tinkar.entity.boundary.CommitBoundary;
import dev.ikm.tinkar.entity.changeset.SchemaIds;
import dev.ikm.tinkar.entity.transaction.StampedWriter;
import dev.ikm.tinkar.fixtures.WithKeyValueProvider;
import dev.ikm.tinkar.schema.TinkarMsg;
import dev.ikm.tinkar.service.proto.CommitEntitiesRequest;
import dev.ikm.tinkar.terms.KernelConcept;
import dev.ikm.tinkar.terms.KernelPattern;
import dev.ikm.tinkar.terms.State;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Commits that did not reach the service are sent again when Komet asks, and the user hears when it is back. */
@ExtendWith(LocalServer.class)
@WithKeyValueProvider(controllerClass = GrpcPrimitiveDataService.Controller.class)
class GrpcSendAgainTest {

    private static final String UNREACHABLE = "Changes not saved. Unable to reach the IKE Service";
    private static final String BACK = "IKE Service reconnected";
    private static final String BACK_WITH_CHANGES = "IKE Service reconnected. Publish your changes again.";

    private final GrpcCommitForwarder forwarder = new GrpcCommitForwarder();
    /** What the user is told, in order: warnings as the journal shows them, and that the service is back. */
    private final List<String> told = new CopyOnWriteArrayList<>();
    private final List<AlertType> outcomes = new ArrayList<>();
    private volatile Set<Long> waiting = Set.of();
    private volatile Set<Long> waitingComponents = Set.of();
    /** What else Komet was told the service does not have. */
    private final List<CommitOutcomes.Rest> rests = new CopyOnWriteArrayList<>();
    private final Subscriber<AlertObject> alertSubscriber = alert -> told.add(
            alert.getAlertTitle() + ". " + alert.getAlertDescription().split("\n\n")[0]);
    private final Subscriber<AlertObject> outcomeSubscriber = outcome -> outcomes.add(outcome.getAlertType());
    private final Subscriber<AlertObject> unsentSubscriber = news -> {
        if (news.getAlertType() == AlertType.SUCCESS) {
            told.add(news.getAlertTitle());
        } else {
            String[] parts = news.getAlertDescription().split(";", -1);
            waiting = nids(parts[0]);
            waitingComponents = nids(parts[1]);
            rests.add(CommitOutcomes.Rest.valueOf(parts[2]));
        }
    };

    @BeforeEach
    void startSession() {
        reset();
        LocalServer.listPatterns(LocalServer.stamp(1_767_225_600_777L),
                KernelPattern.DESCRIPTION_PATTERN, KernelPattern.US_DIALECT_PATTERN, GrpcLocalDataTest.STATED);
        GrpcPrimitiveDataService.Controller.prefetchBootstrapConcepts();
        GrpcPrimitiveDataService.provider().refreshFromServer(List.of());
        OutageNotice.newSession();
        AlertStreams.getRoot().addSubscriberWithWeakReference(alertSubscriber);
        AlertStreams.get(CommitOutcomes.STREAM).addSubscriberWithWeakReference(outcomeSubscriber);
        AlertStreams.get(CommitOutcomes.UNSENT).addSubscriberWithWeakReference(unsentSubscriber);
        forwarder.startup();
        LocalServer.SAVED.clear();
        LocalServer.COMMITS.clear();
    }

    @AfterEach
    void endSession() {
        forwarder.shutdown();
        AlertStreams.getRoot().removeSubscriber(alertSubscriber);
        AlertStreams.get(CommitOutcomes.STREAM).removeSubscriber(outcomeSubscriber);
        AlertStreams.get(CommitOutcomes.UNSENT).removeSubscriber(unsentSubscriber);
        reset();
    }

    private static void reset() {
        LocalServer.everyCallFails = null;
        LocalServer.commitRejection = null;
        LocalServer.rejects = _ -> true;
        LocalServer.commitAnswersAreLost = false;
    }

    private static Set<Long> nids(String separatedByCommas) {
        return separatedByCommas.isEmpty() ? Set.of()
                : Set.of(separatedByCommas.split(",")).stream().map(Long::valueOf).collect(Collectors.toSet());
    }

    private static PublicId newId() {
        return PublicIds.of(UUID.randomUUID());
    }

    private static StampedWriter writer(String name) {
        return StampedWriter.open(name, State.ACTIVE, KernelConcept.USER, KernelConcept.SOLOR_OVERLAY_MODULE,
                KernelConcept.DEVELOPMENT_PATH);
    }

    /** Commits a version of the concept; answers its stamp. */
    private long edit(String name, PublicId concept) {
        outcomes.clear();
        try (StampedWriter writer = writer(name)) {
            writer.concept(concept);
            long stamp = writer.stamp().nid();
            writer.commit();
            return stamp;
        }
    }

    /** Presses Publish in a window that shows these stamps. */
    private void publishAgain(Collection<Long> stamps) {
        outcomes.clear();
        AlertStreams.get(CommitOutcomes.REQUESTS).dispatch(new AlertObject("again",
                stamps.stream().map(String::valueOf).collect(Collectors.joining(",")),
                AlertType.INFORMATION, AlertCategory.COMMIT));
    }

    private static Set<Long> stamps(CommitEntitiesRequest request) {
        return request.getEntitiesList().stream().filter(TinkarMsg::hasStampChronology)
                .map(message -> PrimitiveData.nid(SchemaIds.toPublicId(message.getStampChronology().getPublicId())))
                .collect(Collectors.toSet());
    }

    private static Set<Long> versions(CommitEntitiesRequest request) {
        return request.getEntitiesList().stream().filter(TinkarMsg::hasConceptChronology)
                .flatMap(message -> message.getConceptChronology().getConceptVersionsList().stream())
                .map(version -> PrimitiveData.nid(SchemaIds.toPublicId(version.getStampChronologyPublicId())))
                .collect(Collectors.toSet());
    }

    /** The server never gets a version whose stamp it has not got before, or with it. */
    private static void assertEveryVersionHasItsStamp() {
        Set<Long> held = new HashSet<>();
        for (CommitEntitiesRequest request : LocalServer.SAVED) {
            held.addAll(stamps(request));
            assertTrue(held.containsAll(versions(request)), "a version without its stamp");
        }
    }

    private static List<String> saved() {
        return LocalServer.SAVED.stream().map(CommitEntitiesRequest::getTransactionName).toList();
    }

    private void awaitTold(String message) throws InterruptedException {
        Instant end = Instant.now().plus(Duration.ofSeconds(10));
        while (!told.contains(message) && Instant.now().isBefore(end)) {
            Thread.sleep(20);
        }
        assertTrue(told.contains(message), told.toString());
    }

    @Test
    void afterAnOutage_theSameVersionsAreSent_withTheirStamps() throws Exception {
        PublicId concept = newId();
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        long stamp = edit("Edit", concept);
        assertEquals(Set.of(stamp), waiting);
        assertEquals(List.of(UNREACHABLE), told);
        int versions = EntityHandle.get(PrimitiveData.nid(concept)).expectEntity().versions().size();
        TinkarMsg first = LocalServer.COMMITTED.getLast();

        LocalServer.everyCallFails = null;
        publishAgain(List.of(stamp));

        assertEquals(List.of(AlertType.SUCCESS), outcomes);
        assertEquals(Set.of(), waiting);
        assertEquals(Set.of(stamp), stamps(LocalServer.SAVED.getFirst()));
        assertEquals(first, LocalServer.COMMITTED.getLast(), "what the failed one sent");
        assertEquals(versions, EntityHandle.get(PrimitiveData.nid(concept)).expectEntity().versions().size());

        publishAgain(List.of(stamp));
        assertEquals(List.of("Edit"), saved(), "nothing is left to send");
        assertEquals(List.of(), outcomes);
    }

    @Test
    void aSecondFailure_isTold_andKeepsTheChangesWaiting() {
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        long stamp = edit("Edit", newId());
        publishAgain(List.of(stamp));
        assertEquals(List.of(AlertType.WARNING), outcomes);
        assertEquals(Set.of(stamp), waiting);
        assertEquals(List.of(UNREACHABLE, UNREACHABLE), told);
    }

    @Test
    void twoFailedSavesOfOneConcept_goInOrder_eachWithItsOwnVersion() {
        PublicId concept = newId();
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        long one = edit("One", concept);
        long two = edit("Two", concept);
        assertEquals(Set.of(one, two), waiting);

        LocalServer.everyCallFails = null;
        publishAgain(List.of(two, one));
        assertEquals(List.of("One", "Two"), saved());
        assertEquals(Set.of(one), versions(LocalServer.SAVED.get(0)));
        assertEquals(Set.of(one, two), versions(LocalServer.SAVED.get(1)));
        assertEveryVersionHasItsStamp();
    }

    @Test
    void anEditPublishedAfterwards_bringsTheFailedOneFirst() {
        PublicId concept = newId();
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        edit("Failed", concept);
        LocalServer.everyCallFails = null;
        edit("Next", concept);
        assertEquals(List.of("Failed", "Next"), saved());
        assertEquals(List.of(AlertType.SUCCESS), outcomes);
        assertEquals(Set.of(), waiting);
        assertEveryVersionHasItsStamp();
    }

    @Test
    void anEditStillUncommitted_isNotSentWithTheFailedOne() {
        PublicId concept = newId();
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        long failed = edit("Failed", concept);
        LocalServer.everyCallFails = null;
        try (StampedWriter open = writer("Open")) {
            open.concept(concept);
            publishAgain(List.of(failed));
            assertEquals(Set.of(failed), versions(LocalServer.SAVED.getFirst()));
            open.commit();
        }
        assertEveryVersionHasItsStamp();
    }

    @Test
    void aWindowSendsOnlyWhatItShows_andWhatThatNeeds() {
        PublicId concept = newId();
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        edit("Concept", concept);
        long other = edit("Another", newId());
        long name;
        try (StampedWriter writer = writer("Its name")) {
            writer.fullyQualifiedName(concept, "Lung");
            name = writer.stamp().nid();
            writer.commit();
        }

        LocalServer.everyCallFails = null;
        publishAgain(List.of(name));
        assertEquals(List.of("Concept", "Its name"), saved());
        assertEquals(Set.of(other), waiting);
    }

    @Test
    void anObjection_isNotOfferedAgain_butAProblemIs() {
        LocalServer.commitRejection = "Not your change";
        long refused = edit("Refused", newId());
        assertEquals(Set.of(), waiting);
        publishAgain(List.of(refused));
        assertEquals(List.of("Refused"), LocalServer.COMMITS, "not sent again");

        LocalServer.commitRejection = "There was a problem on the server.";
        long problem = edit("Problem", newId());
        assertEquals(Set.of(problem), waiting);
        assertEquals(List.of("Changes not saved. The IKE Service rejected them",
                "Changes not saved. The IKE Service had a problem"), told);

        LocalServer.commitRejection = null;
        publishAgain(List.of(problem));
        assertEquals(List.of("Problem"), saved());
    }

    @Test
    void whenOnlyTheAnswerWasLost_sendingAgainSendsTheSame() {
        LocalServer.commitAnswersAreLost = true;
        long stamp = edit("Edit", newId());
        assertEquals(Set.of(stamp), waiting);
        LocalServer.commitAnswersAreLost = false;
        publishAgain(List.of(stamp));
        assertEquals(2, LocalServer.SAVED.size());
        assertEquals(LocalServer.SAVED.get(0), LocalServer.SAVED.get(1));
        assertEquals(Set.of(), waiting);
    }

    @Test
    void localData_neverWaits() {
        System.setProperty(CommitBoundary.MODE_PROPERTY, "warn");
        try {
            LocalServer.everyCallFails = Status.UNAVAILABLE;
            var module = GrpcLocalDataTest.newModule(KernelConcept.LOCAL_MODULE);
            try (StampedWriter writer = StampedWriter.open("Local", State.ACTIVE, KernelConcept.USER, module,
                    KernelConcept.DEVELOPMENT_PATH)) {
                writer.concept(newId());
                writer.commit();
            }
            assertEquals(Set.of(), waiting);
            assertEquals(List.of(), LocalServer.COMMITS);
        } finally {
            System.clearProperty(CommitBoundary.MODE_PROPERTY);
        }
    }

    @Test
    void aWindowOpenedLater_learnsWhatWaits() {
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        long stamp = edit("Edit", newId());
        waiting = Set.of();
        publishAgain(List.of());
        assertEquals(Set.of(stamp), waiting);
        assertEquals(List.of("Edit"), LocalServer.COMMITS, "asking sends nothing");
    }

    @Test
    void oneFailedPublish_isEnoughToHearThatTheServiceIsBack_once() throws Exception {
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        long stamp = edit("Edit", newId());
        LocalServer.everyCallFails = null;
        awaitTold(BACK_WITH_CHANGES);
        publishAgain(List.of(stamp));
        edit("Another", newId());
        Thread.sleep(1_500);
        assertEquals(List.of(UNREACHABLE, BACK_WITH_CHANGES), told);
    }

    @Test
    void whenPublishingAgainFindsItBack_theUserIsNotAskedToPublishWhatWasJustSaved() {
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        long stamp = edit("Edit", newId());
        LocalServer.everyCallFails = null;
        publishAgain(List.of(stamp));
        assertEquals(List.of(UNREACHABLE, BACK), told);
    }

    @Test
    void anOutageOnlyReadsMet_endsWithoutAWord() throws Exception {
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        PublicId unread = newId();
        long nid = PrimitiveData.nid(unread);
        for (int i = 0; i < ConnectionBreaker.FAILURES_TO_OPEN + 1; i++) {
            GrpcPrimitiveDataService.provider().refreshFromServer(List.of(List.of(unread.asUuidArray())));
            GrpcPrimitiveDataService.provider().getBytes(nid);
        }
        LocalServer.everyCallFails = null;
        Thread.sleep(2_500);
        edit("Edit", newId());
        assertEquals(List.of(), told);
    }

    @Test
    void theComponentsThatWaitAreTold_untilTheyArrive() {
        PublicId one = newId();
        PublicId another = newId();
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        long first = edit("One", one);
        edit("Another", another);
        assertEquals(Set.of(PrimitiveData.nid(one), PrimitiveData.nid(another)), waitingComponents);

        LocalServer.everyCallFails = null;
        publishAgain(List.of(first));
        assertEquals(Set.of(PrimitiveData.nid(another)), waitingComponents);
        assertEquals(CommitOutcomes.Rest.NONE, rests.getLast());
    }

    @Test
    void whileACommitIsOnItsWay_KometKnows() {
        rests.clear();
        edit("Edit", newId());
        assertEquals(List.of(CommitOutcomes.Rest.SENDING, CommitOutcomes.Rest.NONE), rests);
    }

    @Test
    void aRefusedChangeIsInKometOnly_alsoOnceALaterEditIsAcceptedWithoutIt() {
        PublicId concept = newId();
        LocalServer.commitRejection = "Not your change";
        LocalServer.rejects = request -> request.getTransactionName().equals("Refused");
        edit("Refused", concept);
        assertEquals(Set.of(), waitingComponents);
        assertEquals(CommitOutcomes.Rest.ONLY_IN_KOMET, rests.getLast());

        edit("Accepted", concept);
        assertEquals(List.of("Accepted"), saved());
        assertEquals(CommitOutcomes.Rest.ONLY_IN_KOMET, rests.getLast());
    }

    @Test
    void localDataInACommitThatWaits_isNotAmongWhatWaits() {
        System.setProperty(CommitBoundary.MODE_PROPERTY, "warn");
        try {
            var module = GrpcLocalDataTest.newModule(KernelConcept.LOCAL_MODULE);
            LocalServer.everyCallFails = Status.UNAVAILABLE;
            PublicId forTheService = newId();
            long stamp;
            try (StampedWriter writer = StampedWriter.open("Both", State.ACTIVE, KernelConcept.USER, module,
                    KernelConcept.DEVELOPMENT_PATH)) {
                writer.concept(newId());
                writer.restamp(State.ACTIVE, Long.MAX_VALUE, KernelConcept.USER, KernelConcept.SOLOR_OVERLAY_MODULE,
                        KernelConcept.DEVELOPMENT_PATH);
                writer.concept(forTheService);
                stamp = writer.stamp().nid();
                writer.commit();
            }
            assertEquals(Set.of(PrimitiveData.nid(forTheService)), waitingComponents);
            assertEquals(Set.of(stamp), waiting);
        } finally {
            System.clearProperty(CommitBoundary.MODE_PROPERTY);
        }
    }
}
