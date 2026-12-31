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
import dev.ikm.tinkar.common.id.PublicId;
import dev.ikm.tinkar.common.id.PublicIds;
import dev.ikm.tinkar.common.service.PrimitiveData;
import dev.ikm.tinkar.common.util.broadcast.Subscriber;
import dev.ikm.tinkar.entity.ConceptRecord;
import dev.ikm.tinkar.entity.SemanticRecord;
import dev.ikm.tinkar.entity.StampRecord;
import dev.ikm.tinkar.entity.boundary.BoundaryViolationException;
import dev.ikm.tinkar.entity.boundary.ModuleResidence;
import dev.ikm.tinkar.entity.changeset.SchemaIds;
import dev.ikm.tinkar.entity.graph.DiTreeEntity;
import dev.ikm.tinkar.entity.graph.adaptor.axiom.LogicalAxiom;
import dev.ikm.tinkar.entity.graph.adaptor.axiom.LogicalExpressionBuilder;
import dev.ikm.tinkar.entity.transaction.StampedWriter;
import dev.ikm.tinkar.schema.TinkarMsg;
import dev.ikm.tinkar.terms.ConceptFacade;
import dev.ikm.tinkar.terms.EntityProxy;
import dev.ikm.tinkar.terms.KernelConcept;
import dev.ikm.tinkar.terms.KernelPattern;
import dev.ikm.tinkar.terms.State;
import dev.ikm.tinkar.fixtures.WithKeyValueProvider;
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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Data of a local module stays in the session, and everything else goes to the server as before. The
 * commits are the entity layer's own, against a {@link LocalServer} that lacks the Local, File and
 * Shared modules, as one with an older starter set does.
 */
@ExtendWith(LocalServer.class)
@WithKeyValueProvider(controllerClass = GrpcPrimitiveDataService.Controller.class)
class GrpcLocalDataTest {

    static final KernelPattern STATED = KernelPattern.EL_PLUS_PLUS_STATED_AXIOMS_PATTERN;

    private final GrpcPrimitiveDataService store = GrpcPrimitiveDataService.provider();
    private final GrpcCommitForwarder forwarder = new GrpcCommitForwarder();
    private final List<AlertObject> alerts = new ArrayList<>();
    private final Subscriber<AlertObject> alertSubscriber = alerts::add;

    @BeforeEach
    void startSession() {
        LocalServer.everyCallFails = null;
        LocalServer.commitRejection = null;
        LocalServer.listPatterns(LocalServer.stamp(1_767_225_600_777L),
                KernelPattern.DESCRIPTION_PATTERN, KernelPattern.US_DIALECT_PATTERN, STATED);
        GrpcPrimitiveDataService.Controller.prefetchBootstrapConcepts();
        store.refreshFromServer(List.of());
        LocalServer.COMMITS.clear();
        LocalServer.COMMITTED.clear();
        AlertStreams.getRoot().addSubscriberWithWeakReference(alertSubscriber);
        forwarder.startup();
    }

    @AfterEach
    void endSession() {
        forwarder.shutdown();
        AlertStreams.getRoot().removeSubscriber(alertSubscriber);
    }

    private static ConceptFacade newConcept(String name) {
        return EntityProxy.Concept.make(name, PublicIds.of(UUID.randomUUID()));
    }

    private static DiTreeEntity kindOf(ConceptFacade parent) {
        LogicalExpressionBuilder builder = new LogicalExpressionBuilder();
        builder.NecessarySet(builder.And(new LogicalAxiom.Atom[]{builder.ConceptAxiom(parent)}));
        return (DiTreeEntity) builder.build().sourceGraph();
    }

    private static StampedWriter writer(String name, ConceptFacade module) {
        return StampedWriter.open(name, State.ACTIVE, KernelConcept.USER, module, KernelConcept.DEVELOPMENT_PATH);
    }

    /** Makes a module in this session, written under itself, as a document's own module is. */
    static ConceptFacade newModule(ConceptFacade parent) {
        ConceptFacade module = newConcept("a module");
        ModuleResidence.writeModule(module, parent, () -> {
            try (StampedWriter writer = writer("New module", module)) {
                writer.concept(module.publicId());
                writer.semantic(PublicIds.of(UUID.randomUUID()), STATED.publicId(), module.publicId(), kindOf(parent));
                writer.commit();
            }
        });
        return module;
    }

    /** Commits a named concept under the module. */
    private static ConceptFacade edit(String transaction, ConceptFacade module) {
        ConceptFacade concept = newConcept(transaction);
        try (StampedWriter writer = writer(transaction, module)) {
            writer.concept(concept.publicId());
            writer.fullyQualifiedName(concept.publicId(), transaction);
            writer.commit();
        }
        return concept;
    }

    private static Set<Long> sent() {
        Set<Long> nids = new HashSet<>();
        for (TinkarMsg message : LocalServer.COMMITTED) {
            nids.add(PrimitiveData.nid(SchemaIds.toPublicId(
                    message.hasConceptChronology() ? message.getConceptChronology().getPublicId()
                            : message.hasSemanticChronology() ? message.getSemanticChronology().getPublicId()
                            : message.hasStampChronology() ? message.getStampChronology().getPublicId()
                            : message.getPatternChronology().getPublicId())));
        }
        return nids;
    }

    @Test
    void localDataStaysInTheSession_andTheUserIsToldOnce() {
        ConceptFacade module = newModule(KernelConcept.LOCAL_MODULE);
        edit("A local note", module);
        edit("Another local note", module);

        assertEquals(List.of(), LocalServer.COMMITS);
        assertEquals(1, alerts.size());
        assertFalse(alerts.getFirst().isAdvisory(), "an advisory is not shown to the user");
        assertEquals("Local data isn’t sent to the IKE Service", alerts.getFirst().getAlertTitle());
        assertTrue(alerts.getFirst().getAlertDescription().startsWith("It will be lost when you close Komet.\n\n"),
                alerts.getFirst().getAlertDescription());
    }

    @Test
    void dataOfAFileModuleStaysInTheSession_andIsNotSaidToBeLost() {
        ConceptFacade module = newModule(KernelConcept.FILE_MODULE);
        edit("A document", module);
        edit("Another document", module);

        assertEquals(List.of(), LocalServer.COMMITS);
        assertEquals(1, alerts.size());
        assertTrue(alerts.getFirst().getAlertDescription().startsWith("Only what’s saved in its file is kept when you close Komet.\n\n"),
                alerts.getFirst().getAlertDescription());
    }

    @Test
    void sharedDataAndOrdinaryEditsAreSent_withTheirStamps() {
        ConceptFacade shared = newModule(KernelConcept.SHARED_MODULE);
        ConceptFacade inShared = edit("A shared note", shared);
        ConceptFacade ordinary = edit("An ordinary edit", KernelConcept.SOLOR_OVERLAY_MODULE);

        assertEquals(List.of("New module", "A shared note", "An ordinary edit"), LocalServer.COMMITS);
        assertTrue(sent().containsAll(Set.of(shared.nid(), inShared.nid(), ordinary.nid())));
        assertEquals(3, LocalServer.COMMITTED.stream().filter(TinkarMsg::hasStampChronology).count());
        assertEquals(List.of(), alerts);
    }

    @Test
    void aCommitOfBoth_sendsOnlyTheRest_withoutTheStampOfTheLocalData() {
        ConceptFacade local = newModule(KernelConcept.LOCAL_MODULE);
        ConceptFacade kept = newConcept("kept");
        ConceptFacade shared = newConcept("shared");
        long keptStamp;
        long sharedStamp;
        try (StampedWriter writer = writer("Both", local)) {
            writer.concept(kept.publicId());
            keptStamp = writer.stamp().nid();
            writer.restamp(State.ACTIVE, Long.MAX_VALUE, KernelConcept.USER, KernelConcept.SOLOR_OVERLAY_MODULE,
                    KernelConcept.DEVELOPMENT_PATH);
            writer.concept(shared.publicId());
            sharedStamp = writer.stamp().nid();
            writer.commit();
        }

        assertEquals(List.of("Both"), LocalServer.COMMITS);
        assertEquals(Set.of(shared.nid(), sharedStamp), sent());
        assertFalse(sent().contains(keptStamp));
        assertEquals(1, alerts.size());
    }

    @Test
    void aModuleOfTheServers_isLocalByAnAncestorNotHeldHere() {
        StampRecord stamp = LocalServer.stamp(1_767_225_600_777L);
        ConceptRecord ancestor = LocalServer.concept(PublicIds.of(UUID.randomUUID()), stamp);
        ConceptRecord module = LocalServer.concept(PublicIds.of(UUID.randomUUID()), stamp);
        serveKindOf(ancestor, KernelConcept.LOCAL_MODULE, stamp);
        serveKindOf(module, ConceptFacade.make(ancestor.nid()), stamp);

        edit("A local note", ConceptFacade.make(module.nid()));

        assertEquals(List.of(), LocalServer.COMMITS);
        assertEquals(1, alerts.size());
    }

    @Test
    void aModuleWhoseParentsCouldNotBeRead_isNotTakenForUbiquitousForGood() {
        StampRecord stamp = LocalServer.stamp(1_767_225_600_777L);
        ConceptRecord module = LocalServer.concept(PublicIds.of(UUID.randomUUID()), stamp);
        serveKindOf(module, KernelConcept.LOCAL_MODULE, stamp);
        LocalServer.everyCallFails = Status.UNAVAILABLE;
        edit("While the server is away", ConceptFacade.make(module.nid()));
        assertEquals(List.of("While the server is away"), LocalServer.COMMITS, "a doubt does not keep an edit back");

        LocalServer.everyCallFails = null;
        edit("An ordinary edit", KernelConcept.SOLOR_OVERLAY_MODULE);
        edit("A local note", ConceptFacade.make(module.nid()));

        assertEquals(List.of("While the server is away", "An ordinary edit"), LocalServer.COMMITS);
    }

    @Test
    void anOrdinaryEditThatRefersToLocalData_isRefused_asInALocalKnowledgeBase() {
        ConceptFacade local = edit("A local note", newModule(KernelConcept.LOCAL_MODULE));
        try (StampedWriter writer = writer("Name a local note", KernelConcept.SOLOR_OVERLAY_MODULE)) {
            assertThrows(BoundaryViolationException.class, () -> writer.fullyQualifiedName(local.publicId(), "name"));
        }
        assertEquals(List.of(), LocalServer.COMMITS);
    }

    private void serveKindOf(ConceptRecord concept, ConceptFacade parent, StampRecord stamp) {
        PublicId id = PublicIds.of(UUID.randomUUID());
        SemanticRecord axioms = LocalServer.semantic(id, STATED, concept.nid(), kindOf(parent), stamp);
        LocalServer.serve(concept.publicId(), stamp, concept);
        LocalServer.serveMember(STATED, axioms, stamp);
        // Making those looked the concept up before the server had it: forget that it was not found.
        store.refreshFromServer(List.of(List.of(concept.publicId().asUuidArray())));
    }
}
