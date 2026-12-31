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

import com.google.protobuf.Message;
import dev.ikm.tinkar.common.alert.AlertObject;
import dev.ikm.tinkar.common.alert.AlertStreams;
import dev.ikm.tinkar.common.service.LifecyclePhase;
import dev.ikm.tinkar.common.service.PrimitiveData;
import dev.ikm.tinkar.common.service.ServiceLifecycle;
import dev.ikm.tinkar.common.service.ServiceLifecyclePhase;
import dev.ikm.tinkar.common.util.broadcast.CommitBroadcaster;
import dev.ikm.tinkar.common.util.broadcast.Subscriber;
import dev.ikm.tinkar.entity.Entity;
import dev.ikm.tinkar.entity.EntityHandle;
import dev.ikm.tinkar.entity.EntityService;
import dev.ikm.tinkar.entity.EntityVersion;
import dev.ikm.tinkar.entity.PatternEntity;
import dev.ikm.tinkar.entity.SemanticEntity;
import dev.ikm.tinkar.entity.StampEntity;
import dev.ikm.tinkar.entity.boundary.EntityBoundaries;
import dev.ikm.tinkar.entity.boundary.Residence;
import dev.ikm.tinkar.entity.changeset.SchemaIds;
import dev.ikm.tinkar.entity.transform.EntityToTinkarSchemaTransformer;
import dev.ikm.tinkar.schema.PublicId;
import dev.ikm.tinkar.schema.TinkarMsg;
import dev.ikm.tinkar.service.proto.CommitEntitiesResponse;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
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

    /** The commits of this session the server does not have. */
    private final UnsentCommits unsent = new UnsentCommits();
    /** Stamps whose versions are never sent: those of local data, and those the server refused. */
    private final Set<Long> leftOutStamps = ConcurrentHashMap.newKeySet();

    private final Consumer<CommitBroadcaster.CommitNotification> listener = this::forward;
    /** Held here because the stream holds its subscribers weakly. */
    private final Subscriber<AlertObject> requests = this::onRequest;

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
        AlertStreams.get(CommitOutcomes.REQUESTS).addSubscriberWithWeakReference(requests);
        OutageNotice.setWaiting(unsent::anyWaiting);
        LOG.info("GrpcCommitForwarder installed: local commits will be sent to the remote store");
    }

    @Override
    public void shutdown() {
        CommitBroadcaster.unsubscribe(listener);
        AlertStreams.get(CommitOutcomes.REQUESTS).removeSubscriber(requests);
        OutageNotice.setWaiting(() -> false);
    }

    /**
     * Sends one committed transaction to the server.
     *
     * <p>Runs on the committing thread, which for a UI-driven save is the thread the user is
     * waiting on. That is deliberate: moving the call off-thread would let a failed remote
     * commit pass unnoticed while the local store still shows the edit as saved — the concept
     * looks written but exists only in this process. A visible pause is the better failure mode
     * until the editor can surface a proper progress and error state. A commit that does not reach
     * the server is reported to the user by {@link UnsavedCommitAlerts}, and can be sent again.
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
        OutageNotice.whileSending(() -> {
            UnsentCommits.Commit commit = unsent.add(notification, name);
            unsent.report();
            tell(commit, deliver(commit, true, new HashSet<>()));
        });
    }

    /** Komet asks which commits can be published again, or for those that have the stamps to be sent. */
    private void onRequest(AlertObject request) {
        Set<Long> stampNids = CommitOutcomes.requested(request);
        if (stampNids.isEmpty()) {
            unsent.reportAgain();
        } else {
            OutageNotice.whileSending(() -> sendAgain(stampNids));
        }
    }

    /**
     * Sends again, oldest first, the commits that have one of the stamps. They are already committed
     * here, so what is sent are the same versions with their own stamps, and a server that has them
     * after all, because only its answer was lost, is not changed by it. On the calling thread, like
     * the first time.
     */
    private void sendAgain(Set<Long> stampNids) {
        for (UnsentCommits.Commit commit : unsent.waiting(stampNids)) {
            if (unsent.state(commit) != UnsentCommits.State.WAITING) {
                continue;   // sent since, before one that needed it
            }
            Result result = deliver(commit, false, new HashSet<>());
            tell(commit, result);
            if (result.kind() == Result.Kind.UNANSWERED) {
                return;
            }
        }
    }

    /** What became of a commit. */
    private record Result(Kind kind, String reason) {
        enum Kind { SAVED, NOTHING_TO_SEND, UNANSWERED, REFUSED, NOT_SENT }

        static Result of(Kind kind) {
            return new Result(kind, null);
        }
    }

    /** Says what became of a commit: to the windows which can be published again, then to the user. */
    private void tell(UnsentCommits.Commit commit, Result result) {
        unsent.report();
        switch (result.kind()) {
            case SAVED -> CommitOutcomes.saved();
            case NOTHING_TO_SEND -> { }
            case UNANSWERED -> {
                UnsavedCommitAlerts.unanswered(commit.name);
                OutageNotice.userTold();
            }
            case REFUSED -> UnsavedCommitAlerts.rejected(commit.name, result.reason());
            case NOT_SENT -> UnsavedCommitAlerts.notSent(commit.name);
        }
    }

    /**
     * Sends a commit, after those not saved yet that it builds on, and keeps it among the unsent if
     * the server does not come to have it.
     *
     * @param firstTime whether to say that data of the commit is not meant for the server
     * @param onTheWay  the commits already being delivered for the same one, which are not begun again
     */
    private Result deliver(UnsentCommits.Commit commit, boolean firstTime, Set<UnsentCommits.Commit> onTheWay) {
        onTheWay.add(commit);
        unsent.set(commit, UnsentCommits.State.SENDING);
        Result result;
        try {
            result = send(commit, firstTime, onTheWay);
        } catch (Exception e) {
            // Never let a forwarding failure escape into the committing thread: the local
            // commit has already happened and cannot be undone from here.
            LOG.error("Failed to send commit {} to the remote store: {}",
                    commit.notification.transactionUuid(), e.getMessage(), e);
            if (!(e instanceof StatusRuntimeException status)) {
                result = Result.of(Result.Kind.NOT_SENT);
            } else if (GrpcSearchClient.isUnanswered(status)) {
                result = Result.of(Result.Kind.UNANSWERED);
            } else {
                result = new Result(Result.Kind.REFUSED, ServerReasons.forUser(status));
            }
        }
        switch (result.kind()) {
            case SAVED -> unsent.remove(commit);
            case NOTHING_TO_SEND -> { }     // removed or kept by send
            case UNANSWERED, NOT_SENT -> unsent.set(commit, UnsentCommits.State.WAITING);
            case REFUSED -> unsent.set(commit, ServerReasons.mayPass(result.reason())
                    ? UnsentCommits.State.WAITING : UnsentCommits.State.REFUSED);
        }
        return result;
    }

    /**
     * Sends the commit's entities, each with all its versions but those the server would not have the
     * stamp of: of other commits not saved yet, of ones not committed, and those never to be sent.
     *
     * <p>If an earlier commit it builds on is refused, this one is sent without it. When it is then
     * accepted the earlier one was at fault, and is left out from then on: one version the server
     * refuses must not keep every later edit of its component from being saved.
     */
    private Result send(UnsentCommits.Commit commit, boolean firstTime, Set<UnsentCommits.Commit> onTheWay) {
        CommitBroadcaster.CommitNotification notification = commit.notification;
        String name = commit.name;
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
        Set<Long> meantStamps = new HashSet<>();
        for (long stampNid : notification.stampNids()) {
            if (!leftOutStamps.contains(stampNid) && (!isLocal(stampNid) || isCited(stampNid, entities))) {
                meantStamps.add(stampNid);
            }
        }
        unsent.setMeant(commit, meantStamps, nidsOf(entities));
        if (firstTime) {
            keptLocal.forEach(savedInFile -> UnsavedCommitAlerts.keptLocal(name, savedInFile));
        }

        List<UnsentCommits.Commit> refusedEarlier = new ArrayList<>();
        for (UnsentCommits.Commit earlier : neededBy(commit, entities)) {
            // One may have been delivered meanwhile, for another.
            if (onTheWay.contains(earlier) || unsent.state(earlier) == UnsentCommits.State.SENDING) {
                continue;
            }
            Result result = deliver(earlier, false, onTheWay);
            if (result.kind() == Result.Kind.UNANSWERED) {
                return result;
            }
            if (result.kind() == Result.Kind.REFUSED) {
                refusedEarlier.add(earlier);
            }
        }

        List<Entity<?>> sent = new ArrayList<>();
        List<Entity<?>> unsendable = new ArrayList<>();
        for (Entity<?> entity : entities) {
            if (entity instanceof SemanticEntity<?> semantic && !sendable(semantic.patternNid(), patternsInCommit)) {
                unsendable.add(entity);
                left++;
                continue;
            }
            sent.add(entity);
        }
        if (left > 0) {
            LOG.debug("Commit {}: left out {} component(s): Komet's own scaffolding, or semantics of patterns the server does not hold",
                    notification.transactionUuid(), left);
        }
        if (!unsendable.isEmpty() && firstTime) {
            CommitOutcomes.keptInKomet();
        }
        if (sent.isEmpty()) {
            if (!unsendable.isEmpty()) {
                unsent.set(commit, UnsentCommits.State.KEPT);
            } else {
                unsent.remove(commit);
            }
            LOG.debug("Commit {} had no entities to send", notification.transactionUuid());
            return Result.of(Result.Kind.NOTHING_TO_SEND);
        }

        List<Long> own = new ArrayList<>();
        for (long stampNid : notification.stampNids()) {
            if (!leftOutStamps.contains(stampNid) && (!isLocal(stampNid) || isCited(stampNid, sent))) {
                own.add(stampNid);
            }
        }
        Set<Long> without = unsent.stampsOfOthers(commit);
        without.addAll(leftOutStamps);
        CommitEntitiesResponse response = GrpcSearchClient.get().commitEntities(messages(own, sent, without), name);
        if (!response.getSuccess()) {
            LOG.error("Remote store rejected commit '{}': {}", name, response.getErrorMessage());
            return new Result(Result.Kind.REFUSED, ServerReasons.forUser(response.getErrorMessage()));
        }
        // Patterns sent are the server's now; their semantics travel from here on.
        GrpcPrimitiveDataService store = GrpcPrimitiveDataService.provider();
        patternsInCommit.forEach(store::serverNowHolds);
        LOG.info("Committed {} entities to the remote store ({})", response.getEntitiesCommitted(), name);
        for (UnsentCommits.Commit refused : refusedEarlier) {
            LOG.warn("Commit '{}' was accepted without the earlier '{}', which is not sent again", name, refused.name);
            for (long stampNid : refused.notification.stampNids()) {
                leftOutStamps.add(stampNid);
            }
            unsent.giveUp(refused);
        }
        unsent.saved(nidsOf(sent), nidsOf(unsendable));
        return Result.of(Result.Kind.SAVED);
    }

    private static Set<Long> nidsOf(List<Entity<?>> entities) {
        Set<Long> nids = new HashSet<>();
        entities.forEach(entity -> nids.add(entity.nid()));
        return nids;
    }

    /**
     * The unsent commits this one builds on, oldest first: older ones of the same components, and any
     * of a component this one refers to without having it, as a semantic does to its concept.
     */
    private List<UnsentCommits.Commit> neededBy(UnsentCommits.Commit commit, List<Entity<?>> entities) {
        List<UnsentCommits.Commit> others = unsent.notSending();
        if (others.isEmpty()) {
            return List.of();
        }
        Set<Long> own = new HashSet<>();
        for (long componentNid : commit.notification.componentNids()) {
            own.add(componentNid);
        }
        Set<Long> referredTo = new HashSet<>();
        List<Long> stamps = Arrays.stream(commit.notification.stampNids()).boxed().toList();
        messages(stamps, entities, Set.of()).forEach(message -> addReferences(message, referredTo));
        referredTo.removeAll(own);
        return others.stream().filter(other -> UnsentCommits.holdsAny(other.notification.componentNids(), referredTo)
                || unsent.isOlder(other, commit)
                        && UnsentCommits.holdsAny(other.notification.componentNids(), own)).toList();
    }

    /** Adds the nid of every component a message names, wherever in it. */
    private static void addReferences(Message message, Set<Long> nids) {
        if (message instanceof PublicId publicId) {
            if (SchemaIds.hasUuids(publicId)) {
                nids.add(PrimitiveData.nid(SchemaIds.toPublicId(publicId)));
            }
            return;
        }
        for (Object value : message.getAllFields().values()) {
            if (value instanceof Message nested) {
                addReferences(nested, nids);
            } else if (value instanceof List<?> list) {
                for (Object element : list) {
                    if (element instanceof Message nested) {
                        addReferences(nested, nids);
                    }
                }
            }
        }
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
            Set<Long> omittedStamps = new HashSet<>();
            for (EntityVersion version : entity.versions()) {
                if (version.uncommitted() || withoutStamps.contains(version.stampNid())) {
                    omittedStamps.add(version.stampNid());
                }
            }
            List<PublicId> omitted = omittedStamps.stream()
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
}
