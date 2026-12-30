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

import dev.ikm.tinkar.common.service.LifecyclePhase;
import dev.ikm.tinkar.common.service.ServiceLifecycle;
import dev.ikm.tinkar.common.service.ServiceLifecyclePhase;
import dev.ikm.tinkar.common.util.broadcast.CommitBroadcaster;
import dev.ikm.tinkar.entity.Entity;
import dev.ikm.tinkar.entity.EntityHandle;
import dev.ikm.tinkar.entity.EntityService;
import dev.ikm.tinkar.entity.EntityVersion;
import dev.ikm.tinkar.entity.PatternEntity;
import dev.ikm.tinkar.entity.SemanticEntity;
import dev.ikm.tinkar.entity.StampEntity;
import dev.ikm.tinkar.entity.boundary.EntityBoundaries;
import dev.ikm.tinkar.entity.boundary.Residence;
import dev.ikm.tinkar.entity.transform.EntityToTinkarSchemaTransformer;
import dev.ikm.tinkar.schema.PublicId;
import dev.ikm.tinkar.schema.TinkarMsg;
import dev.ikm.tinkar.service.proto.CommitEntitiesResponse;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Sends locally-committed entities to the remote store.
 *
 * <p>In gRPC mode {@link GrpcPrimitiveDataService} is an in-memory store: a commit lands there
 * and nowhere else, so an edit is lost when the client exits and is invisible to every other
 * client and to search, which the server answers. This forwards each committed transaction on
 * to the server, which is the only durable store in this deployment.
 *
 * <p>Driven by {@link CommitBroadcaster} rather than by {@code merge()}, because a single
 * concept save produces several entities — the concept, its description semantic, its axiom
 * semantic, their stamps — as separate {@code merge()} calls. Forwarding per merge would let a
 * half-written concept reach the server; the broadcaster fires once per transaction, which is
 * the boundary that matters. Modelled on {@code CommitEventBridge}, which subscribes the same way.
 *
 * <p>Runs at {@link ServiceLifecyclePhase#CORE_SERVICES}, after {@code DATA_LOAD}, so the
 * initial dataset load is not re-sent to the server as a client edit.
 *
 * <p>Data of a local module, saved in a file or not, stays in this session, as the change set writer
 * keeps it out of the change sets that are exchanged. The user is told once.
 *
 * <p>Inert unless the gRPC client is initialised, so this is harmless when Komet is running
 * against a local datastore and the plugin merely happens to be on the path.
 */
@LifecyclePhase(value = ServiceLifecyclePhase.CORE_SERVICES, subPriority = 20)
public class GrpcCommitForwarder implements ServiceLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(GrpcCommitForwarder.class);

    /**
     * The commit narrator's comments (komet-claude-plugin, {@code CommentWriter}), which stay in the
     * session that wrote them. They are authored by the identity concepts whose seeding is not
     * forwarded either, and the server rejected them for citing components it does not hold.
     */
    private static final String NARRATIONS = "komet-narrator";

    /**
     * Transactions that seed client-local scaffolding and are never forwarded.
     *
     * <p>Each is written at startup by a named seeder — {@code PatternDefinitionSeeder}
     * (komet/knowledge-layout) and {@code NarratorIdentity} (komet-claude-plugin) — to make the
     * client's own store usable. The clause editor had a seeder here too; its terms are the
     * starter set's since IKE-Network/ike-issues#1468, and it writes none at startup.
     * Against a local datastore that is a one-off: the seed persists, {@code isPresent()} finds
     * it next launch, and the seeder does nothing. In gRPC mode neither half holds. The client
     * store is ephemeral, so the seeder runs every launch; and
     * {@code GrpcPrimitiveDataService.hasPublicId} only consults the in-memory map, so the
     * seeder cannot see that the server already has these patterns however many times they are
     * sent. Forwarding therefore writes every client's scaffolding into a dataset shared with
     * everyone else, on every launch, and never converges. Measured at 52 commits and 4.1s of
     * round-trips on the JavaFX thread, just to open a journal.
     *
     * <p>Matched exactly rather than by prefix: a deny-list that over-matches drops a real
     * edit, and that failure is silent.
     */
    private static final Set<String> CLIENT_LOCAL_TRANSACTIONS = Set.of(
            "Seed pattern-definition patterns",
            "komet-narrator-identity-seed",
            NARRATIONS);

    /** Transaction names already reported as skipped, so the log says it once rather than per commit. */
    private final Set<String> reportedSkips = ConcurrentHashMap.newKeySet();

    /** Stamps of this session whose commit did not reach the server. */
    private final Set<Long> missingStamps = ConcurrentHashMap.newKeySet();
    /** Stamps whose versions are never sent: those of local data, and those the server refused. */
    private final Set<Long> leftOutStamps = ConcurrentHashMap.newKeySet();

    private final Consumer<CommitBroadcaster.CommitNotification> listener = this::forward;

    /**
     * Whether a semantic of the pattern goes to the server: its pattern is on the server, or is
     * sent in the same commit. A semantic of a pattern the server does not hold would arrive there
     * without its pattern, as the pattern-definition semantics once did.
     */
    private static boolean sendable(long patternNid, Set<Long> patternsInCommit) {
        return patternsInCommit.contains(patternNid)
                || GrpcPrimitiveDataService.provider().serverHoldsPattern(patternNid);
    }

    /**
     * Where an entity's data belongs: the residence of the module of its latest version, as the change
     * set writer reads it. The module's parents are fetched from the server if they are not held here.
     *
     * <p>A module none of whose parents says otherwise is ubiquitous, and so is one whose parents could
     * not be fetched, so that a doubt never keeps an edit from the server. A module made in this session
     * is held here with its parents, so there is no doubt about it.
     */
    private static Residence residenceOf(Entity<?> entity) {
        EntityVersion latest = null;
        for (EntityVersion version : entity.versions()) {
            if (latest == null || version.time() >= latest.time()) {
                latest = version;
            }
        }
        return latest == null ? Residence.UBIQUITOUS : EntityBoundaries.stampResidence(latest.stampNid()).residence();
    }

    /** Whether a version of any of the entities is written under the stamp. */
    private static boolean isCited(long stampNid, List<Entity<?>> entities) {
        return entities.stream().anyMatch(entity -> entity.versions().anySatisfy(
                version -> version.stampNid() == stampNid));
    }

    @Override
    public void startup() {
        CommitBroadcaster.subscribe(listener);
        LOG.info("GrpcCommitForwarder installed: local commits will be sent to the remote store");
    }

    @Override
    public void shutdown() {
        CommitBroadcaster.unsubscribe(listener);
    }

    /**
     * Sends one committed transaction to the server.
     *
     * <p>Runs on the committing thread, which for a UI-driven save is the thread the user is
     * waiting on. That is deliberate: moving the call off-thread would let a failed remote
     * commit pass unnoticed while the local store still shows the edit as saved — the concept
     * looks written but exists only in this process. A visible pause is the better failure mode
     * until the editor can surface a proper progress and error state. A commit that does not reach
     * the server is reported to the user by {@link UnsavedCommitAlerts}.
     */
    private void forward(CommitBroadcaster.CommitNotification notification) {
        if (!GrpcSearchClient.isAvailable()) {
            // Local datastore mode — the commit is already durable where it landed.
            return;
        }
        String transactionName = notification.transactionName();
        if (transactionName != null && CLIENT_LOCAL_TRANSACTIONS.contains(transactionName)) {
            // Logged once per name: silence is the failure mode a deny-list has to guard against.
            if (reportedSkips.add(transactionName)) {
                LOG.info("Not forwarding '{}' — it stays in this session, and is not a user edit", transactionName);
            }
            return;
        }

        String name = transactionName == null || transactionName.isBlank()
                ? "Komet commit " + notification.transactionUuid()
                : transactionName;
        try {
            List<Entity<?>> entities = new ArrayList<>();
            Set<Long> patternsInCommit = new HashSet<>();
            int left = 0;
            Set<Boolean> keptLocal = new HashSet<>();   // whether each kind held back is saved in a file
            for (long componentNid : notification.componentNids()) {
                Entity<?> entity = EntityHandle.get(componentNid).orNull();
                if (entity == null) {
                    continue;
                }
                if (ClientLocalScaffolding.contains(entity)) {
                    left++;
                    continue;
                }
                Residence residence = residenceOf(entity);
                if (residence.local()) {
                    keptLocal.add(residence.savedInFile());
                    continue;
                }
                if (entity instanceof PatternEntity<?>) {
                    patternsInCommit.add(entity.nid());
                }
                entities.add(entity);
            }
            if (!keptLocal.isEmpty()) {
                for (long stampNid : notification.stampNids()) {
                    if (isLocal(stampNid)) {
                        leftOutStamps.add(stampNid);
                    }
                }
            }
            keptLocal.forEach(savedInFile -> UnsavedCommitAlerts.keptLocal(name, savedInFile));
            List<Entity<?>> sent = new ArrayList<>();
            boolean unsendable = false;
            for (Entity<?> entity : entities) {
                if (entity instanceof SemanticEntity<?> semantic && !sendable(semantic.patternNid(), patternsInCommit)) {
                    unsendable = true;
                    left++;
                    continue;
                }
                sent.add(entity);
            }
            if (left > 0) {
                LOG.debug("Commit {}: left out {} component(s): Komet's own scaffolding, or semantics of patterns the server does not hold",
                        notification.transactionUuid(), left);
            }

            if (unsendable) {
                CommitOutcomes.keptInKomet();
            }
            if (sent.isEmpty()) {
                if (unsendable) {
                    noteMissing(notification);
                }
                LOG.debug("Commit {} had no entities to send", notification.transactionUuid());
                return;
            }

            CommitEntitiesResponse response = send(notification, sent, name);
            if (response.getSuccess()) {
                // Patterns sent are the server's now; their semantics travel from here on.
                GrpcPrimitiveDataService store = GrpcPrimitiveDataService.provider();
                patternsInCommit.forEach(store::serverNowHolds);
                LOG.info("Committed {} entities to the remote store ({})",
                        response.getEntitiesCommitted(), name);
                CommitOutcomes.saved();
            } else {
                noteMissing(notification);
                LOG.error("Remote store rejected commit '{}': {}", name, response.getErrorMessage());
                UnsavedCommitAlerts.rejected(name, ServerReasons.forUser(response.getErrorMessage()));
            }
        } catch (Exception e) {
            // Never let a forwarding failure escape into the committing thread: the local
            // commit has already happened and cannot be undone from here.
            noteMissing(notification);
            LOG.error("Failed to send commit {} to the remote store: {}",
                    notification.transactionUuid(), e.getMessage(), e);
            if (!(e instanceof StatusRuntimeException status)) {
                UnsavedCommitAlerts.notSent(name);
            } else if (GrpcSearchClient.isUnanswered(status)) {
                UnsavedCommitAlerts.unanswered(name);
            } else {
                UnsavedCommitAlerts.rejected(name, ServerReasons.forUser(status));
            }
        }
    }

    /**
     * Sends the entities, each with all its versions, and the stamps of this commit. A version whose
     * own commit failed goes with its stamp too, or the server would hold the version without it.
     *
     * <p>If that is refused, the commit is sent once more without those earlier versions. When it is
     * then accepted they were the cause, and are left out from then on: one version the server refuses
     * must not keep every later edit of its component from being saved.
     */
    private CommitEntitiesResponse send(CommitBroadcaster.CommitNotification notification,
                                        List<Entity<?>> entities, String name) {
        List<Long> own = new ArrayList<>();
        for (long stampNid : notification.stampNids()) {
            if (!leftOutStamps.contains(stampNid) && (!isLocal(stampNid) || isCited(stampNid, entities))) {
                own.add(stampNid);
            }
        }
        List<Long> earlier = missingStamps.stream()
                .filter(stampNid -> !own.contains(stampNid) && isCited(stampNid, entities)).toList();
        CommitEntitiesResponse response;
        if (earlier.isEmpty()) {
            response = GrpcSearchClient.get().commitEntities(messages(own, entities, leftOutStamps), name);
        } else {
            List<Long> all = new ArrayList<>(earlier);
            all.addAll(own);
            try {
                response = GrpcSearchClient.get().commitEntities(messages(all, entities, leftOutStamps), name);
            } catch (RuntimeException e) {
                if (e instanceof StatusRuntimeException status && GrpcSearchClient.isUnanswered(status)) {
                    throw e;
                }
                LOG.warn("Commit '{}' could not be sent with earlier unsaved versions: {}", name, e.toString());
                response = null;
            }
            if (response == null || !response.getSuccess()) {
                Set<Long> without = new HashSet<>(leftOutStamps);
                without.addAll(earlier);
                response = GrpcSearchClient.get().commitEntities(messages(own, entities, without), name);
                if (response.getSuccess()) {
                    LOG.warn("Commit '{}' was accepted only without {} earlier unsaved version stamp(s)", name, earlier.size());
                    leftOutStamps.addAll(earlier);
                }
            }
        }
        if (response.getSuccess()) {
            own.forEach(missingStamps::remove);
            earlier.forEach(missingStamps::remove);
        }
        return response;
    }

    /**
     * The commit's messages. Stamps first, matching the order the server stores them in: an entity
     * version cites its stamp, so the stamp has to be resolvable before that entity is read.
     */
    private static List<TinkarMsg> messages(List<Long> stampNids, List<Entity<?>> entities, Set<Long> withoutStamps) {
        EntityToTinkarSchemaTransformer transformer = EntityToTinkarSchemaTransformer.getInstance();
        List<TinkarMsg> messages = new ArrayList<>();
        for (long stampNid : stampNids) {
            StampEntity<?> stamp = EntityService.get().getStampFast(stampNid);
            if (stamp != null) {
                messages.add(transformer.transform(stamp));
            }
        }
        for (Entity<?> entity : entities) {
            List<PublicId> omitted = withoutStamps.stream()
                    .filter(stampNid -> isCited(stampNid, List.of(entity)))
                    .map(stampNid -> transformer.transform((Entity<?>) EntityService.get().getStampFast(stampNid))
                            .getStampChronology().getPublicId())
                    .toList();
            TinkarMsg message = transformer.transform(entity);
            messages.add(omitted.isEmpty() ? message : withoutVersions(message, omitted));
        }
        return messages;
    }

    private static TinkarMsg withoutVersions(TinkarMsg message, List<PublicId> stamps) {
        TinkarMsg.Builder builder = message.toBuilder();
        switch (message.getValueCase()) {
            case CONCEPT_CHRONOLOGY -> builder.getConceptChronologyBuilder().clearConceptVersions()
                    .addAllConceptVersions(message.getConceptChronology().getConceptVersionsList().stream()
                            .filter(version -> !stamps.contains(version.getStampChronologyPublicId())).toList());
            case SEMANTIC_CHRONOLOGY -> builder.getSemanticChronologyBuilder().clearSemanticVersions()
                    .addAllSemanticVersions(message.getSemanticChronology().getSemanticVersionsList().stream()
                            .filter(version -> !stamps.contains(version.getStampChronologyPublicId())).toList());
            case PATTERN_CHRONOLOGY -> builder.getPatternChronologyBuilder().clearPatternVersions()
                    .addAllPatternVersions(message.getPatternChronology().getPatternVersionsList().stream()
                            .filter(version -> !stamps.contains(version.getStampChronologyPublicId())).toList());
            default -> { }
        }
        return builder.build();
    }

    private static boolean isLocal(long stampNid) {
        return EntityBoundaries.stampResidence(stampNid).residence().local();
    }

    /** Remembers that the server lacks the commit's stamps, so that a later edit of the same components brings them. */
    private void noteMissing(CommitBroadcaster.CommitNotification notification) {
        for (long stampNid : notification.stampNids()) {
            if (!leftOutStamps.contains(stampNid)) {
                missingStamps.add(stampNid);
            }
        }
    }
}
