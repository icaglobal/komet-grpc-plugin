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

import dev.ikm.tinkar.common.alert.AlertObject;
import dev.ikm.tinkar.common.alert.AlertStreams;
import dev.ikm.tinkar.common.alert.AlertType;
import dev.ikm.tinkar.common.id.PublicId;
import dev.ikm.tinkar.common.id.PublicIds;
import dev.ikm.tinkar.common.service.PrimitiveData;
import dev.ikm.tinkar.common.util.broadcast.Subscriber;
import dev.ikm.tinkar.entity.boundary.CommitBoundary;
import dev.ikm.tinkar.entity.changeset.SchemaIds;
import dev.ikm.tinkar.entity.transaction.StampedWriter;
import dev.ikm.tinkar.fixtures.WithKeyValueProvider;
import dev.ikm.tinkar.schema.TinkarMsg;
import dev.ikm.tinkar.service.proto.CommitEntitiesRequest;
import dev.ikm.tinkar.terms.ConceptFacade;
import dev.ikm.tinkar.terms.KernelConcept;
import dev.ikm.tinkar.terms.KernelPattern;
import dev.ikm.tinkar.terms.State;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * What a commit brings of earlier ones that did not reach the server, and what each commit is said to
 * have come to. The server must never be sent a version without the stamp it cites, unless it has it.
 */
@ExtendWith(LocalServer.class)
@WithKeyValueProvider(controllerClass = GrpcPrimitiveDataService.Controller.class)
class GrpcLaterEditTest {

    private final GrpcCommitForwarder forwarder = new GrpcCommitForwarder();
    private final List<AlertType> outcomes = new ArrayList<>();
    private final Subscriber<AlertObject> outcomeSubscriber = outcome -> outcomes.add(outcome.getAlertType());
    private final PublicId concept = PublicIds.of(UUID.randomUUID());

    @BeforeEach
    void startSession() {
        LocalServer.everyCallFails = null;
        LocalServer.commitRejection = null;
        LocalServer.listPatterns(LocalServer.stamp(1_767_225_600_777L),
                KernelPattern.DESCRIPTION_PATTERN, KernelPattern.US_DIALECT_PATTERN, GrpcLocalDataTest.STATED);
        GrpcPrimitiveDataService.Controller.prefetchBootstrapConcepts();
        GrpcPrimitiveDataService.provider().refreshFromServer(List.of());
        LocalServer.COMMITS.clear();
        LocalServer.COMMITTED.clear();
        AlertStreams.get(CommitOutcomes.STREAM).addSubscriberWithWeakReference(outcomeSubscriber);
        forwarder.startup();
    }

    @AfterEach
    void endSession() {
        forwarder.shutdown();
        AlertStreams.get(CommitOutcomes.STREAM).removeSubscriber(outcomeSubscriber);
        LocalServer.everyCallFails = null;
        LocalServer.commitRejection = null;
        LocalServer.rejects = _ -> true;
    }

    /** Commits a version of the concept, and forgets what was sent before it. Answers its stamp. */
    private long edit(ConceptFacade module) {
        LocalServer.COMMITS.clear();
        LocalServer.COMMITTED.clear();
        outcomes.clear();
        try (StampedWriter writer = StampedWriter.open("Edit", State.ACTIVE, KernelConcept.USER, module,
                KernelConcept.DEVELOPMENT_PATH)) {
            writer.concept(concept);
            long stamp = writer.stamp().nid();
            writer.commit();
            return stamp;
        }
    }

    private long edit() {
        return edit(KernelConcept.SOLOR_OVERLAY_MODULE);
    }

    private static long nid(dev.ikm.tinkar.schema.PublicId id) {
        return PrimitiveData.nid(SchemaIds.toPublicId(id));
    }

    private static Set<Long> stamps(List<TinkarMsg> messages) {
        Set<Long> nids = new HashSet<>();
        messages.stream().filter(TinkarMsg::hasStampChronology)
                .forEach(message -> nids.add(nid(message.getStampChronology().getPublicId())));
        return nids;
    }

    private static Set<Long> cited(List<TinkarMsg> messages) {
        Set<Long> nids = new HashSet<>();
        messages.stream().filter(TinkarMsg::hasConceptChronology)
                .flatMap(message -> message.getConceptChronology().getConceptVersionsList().stream())
                .forEach(version -> nids.add(nid(version.getStampChronologyPublicId())));
        return nids;
    }

    private static void assertSent(Set<Long> stamps, Set<Long> versions) {
        assertEquals(stamps, stamps(LocalServer.COMMITTED), "stamps sent");
        assertEquals(versions, cited(LocalServer.COMMITTED), "versions sent");
    }

    private static boolean brings(CommitEntitiesRequest request, long stamp) {
        return cited(request.getEntitiesList()).contains(stamp);
    }

    @Test
    void anEditAfterOneTheServerDidNotGet_bringsBothStamps_once() {
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        long unsaved = edit();
        assertEquals(List.of(AlertType.WARNING), outcomes);

        LocalServer.everyCallFails = null;
        long second = edit();
        assertSent(Set.of(unsaved, second), Set.of(unsaved, second));
        assertEquals(List.of(AlertType.SUCCESS), outcomes);

        long third = edit();
        assertSent(Set.of(third), Set.of(unsaved, second, third));
    }

    @Test
    void anOrdinaryCommit_andOneOfAnotherComponent_bringNothingMore() {
        long first = edit();
        long second = edit();
        assertSent(Set.of(second), Set.of(first, second));

        LocalServer.everyCallFails = Status.UNAVAILABLE;
        edit();
        LocalServer.everyCallFails = null;
        LocalServer.COMMITTED.clear();
        try (StampedWriter writer = StampedWriter.open("Another", State.ACTIVE, KernelConcept.USER,
                KernelConcept.SOLOR_OVERLAY_MODULE, KernelConcept.DEVELOPMENT_PATH)) {
            writer.concept(PublicIds.of(UUID.randomUUID()));
            long other = writer.stamp().nid();
            writer.commit();
            assertSent(Set.of(other), Set.of(other));
        }
    }

    @Test
    void aVersionTheServerRefuses_doesNotKeepLaterEditsFromBeingSaved() {
        LocalServer.commitRejection = "Not your change";
        long refused = edit();
        assertEquals(List.of(AlertType.WARNING), outcomes);

        LocalServer.rejects = request -> brings(request, refused);
        long second = edit();
        assertEquals(List.of("Edit", "Edit"), LocalServer.COMMITS, "sent again without the refused version");
        assertEquals(List.of(AlertType.SUCCESS), outcomes);

        long third = edit();
        assertEquals(List.of("Edit"), LocalServer.COMMITS);
        assertSent(Set.of(third), Set.of(second, third));
    }

    @Test
    void aVersionRefusedForAReasonThatPassed_isSavedWithTheNextEdit() {
        LocalServer.commitRejection = "There was a problem on the server.";
        long first = edit();
        long second = edit();
        assertEquals(List.of(AlertType.WARNING), outcomes, "one outcome, though sent twice");

        LocalServer.commitRejection = null;
        long third = edit();
        assertSent(Set.of(first, second, third), Set.of(first, second, third));
    }

    /** Komet refuses such an edit unless it is set only to warn. */
    @Test
    void versionsOfLocalData_areNotBroughtByALaterEdit() {
        System.setProperty(CommitBoundary.MODE_PROPERTY, "warn");
        try {
            edit(GrpcLocalDataTest.newModule(KernelConcept.LOCAL_MODULE));
            assertEquals(List.of(), LocalServer.COMMITS);
            assertEquals(List.of(AlertType.INFORMATION), outcomes);

            long shared = edit();
            assertSent(Set.of(shared), Set.of(shared));
            assertEquals(List.of(AlertType.SUCCESS), outcomes);
        } finally {
            System.clearProperty(CommitBoundary.MODE_PROPERTY);
        }
    }
}
