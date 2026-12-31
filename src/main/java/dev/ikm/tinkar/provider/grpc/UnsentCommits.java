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

import dev.ikm.tinkar.common.util.broadcast.CommitBroadcaster.CommitNotification;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The commits of this session that the service does not have, oldest first. They are final in Komet's
 * own store, so sending one again sends the same versions with the same stamps.
 */
final class UnsentCommits {

    enum State {
        /** On its way. */
        SENDING,
        /** Can be published again. */
        WAITING,
        /** Refused for a reason that would only repeat. */
        REFUSED,
        /** Semantics of patterns the service does not hold: sent once it holds them. */
        KEPT
    }

    static final class Commit {
        final CommitNotification notification;
        final String name;
        private State state = State.SENDING;
        /** What of it is meant for the service: not local data, nor Komet's own scaffolding. */
        private Set<Long> stampNids;
        private Set<Long> componentNids;

        private Commit(CommitNotification notification, String name) {
            this.notification = notification;
            this.name = name;
            this.stampNids = setOf(notification.stampNids());
            this.componentNids = setOf(notification.componentNids());
        }
    }

    private final List<Commit> commits = new ArrayList<>();
    /** Semantics left out of commits that were saved, as the service does not hold their patterns. */
    private final Set<Long> leftOut = new HashSet<>();
    /** Whether a refused commit was given up, once a later one was accepted without it. */
    private boolean gaveUpRefused;
    private CommitOutcomes.Unsent reported = new CommitOutcomes.Unsent(Set.of(), Set.of(), CommitOutcomes.Rest.NONE);

    synchronized Commit add(CommitNotification notification, String name) {
        Commit commit = new Commit(notification, name);
        commits.add(commit);
        return commit;
    }

    synchronized void remove(Commit commit) {
        commits.remove(commit);
    }

    /** Removes one the service refused for good; its changes stay in Komet only. */
    synchronized void giveUp(Commit refused) {
        gaveUpRefused = true;
        commits.remove(refused);
    }

    /** Says what of the commit is meant for the service. */
    synchronized void setMeant(Commit commit, Set<Long> stampNids, Set<Long> componentNids) {
        commit.stampNids = Set.copyOf(stampNids);
        commit.componentNids = Set.copyOf(componentNids);
    }

    /** The service has these components' changes, and was not sent those. */
    synchronized void saved(Set<Long> sent, Set<Long> notSent) {
        leftOut.removeAll(sent);
        leftOut.addAll(notSent);
    }

    synchronized void set(Commit commit, State state) {
        commit.state = state;
    }

    synchronized State state(Commit commit) {
        return commit.state;
    }

    /** Those not on their way, oldest first. */
    synchronized List<Commit> notSending() {
        return commits.stream().filter(commit -> commit.state != State.SENDING).toList();
    }

    /** The commits that can be published again and have one of the stamps, oldest first. */
    synchronized List<Commit> waiting(Set<Long> stampNids) {
        return commits.stream().filter(commit -> commit.state == State.WAITING
                && holdsAny(commit.notification.stampNids(), stampNids)).toList();
    }

    synchronized boolean anyWaiting() {
        return commits.stream().anyMatch(commit -> commit.state == State.WAITING);
    }

    synchronized boolean isOlder(Commit commit, Commit than) {
        return commits.indexOf(commit) < commits.indexOf(than);
    }

    /** The stamps of every commit here but this one. */
    synchronized Set<Long> stampsOfOthers(Commit commit) {
        Set<Long> stamps = new HashSet<>();
        for (Commit other : commits) {
            if (other != commit) {
                for (long stampNid : other.notification.stampNids()) {
                    stamps.add(stampNid);
                }
            }
        }
        return stamps;
    }

    /** Tells Komet's windows which changes can be published again, if that has changed. */
    void report() {
        CommitOutcomes.Unsent now = unsent();
        synchronized (this) {
            if (now.equals(reported)) {
                return;
            }
            reported = now;
        }
        CommitOutcomes.unsent(now);
    }

    /** Tells them in any case, when asked. */
    void reportAgain() {
        CommitOutcomes.unsent(unsent());
    }

    private synchronized CommitOutcomes.Unsent unsent() {
        Set<Long> stamps = new HashSet<>();
        Set<Long> components = new HashSet<>();
        boolean sending = false;
        boolean onlyInKomet = gaveUpRefused || !leftOut.isEmpty();
        for (Commit commit : commits) {
            switch (commit.state) {
                case WAITING -> {
                    stamps.addAll(commit.stampNids);
                    components.addAll(commit.componentNids);
                }
                case SENDING -> sending = true;
                case REFUSED, KEPT -> onlyInKomet = true;
            }
        }
        return new CommitOutcomes.Unsent(stamps, components, sending ? CommitOutcomes.Rest.SENDING
                : onlyInKomet ? CommitOutcomes.Rest.ONLY_IN_KOMET : CommitOutcomes.Rest.NONE);
    }

    private static Set<Long> setOf(long[] nids) {
        return Arrays.stream(nids).boxed().collect(Collectors.toUnmodifiableSet());
    }

    static boolean holdsAny(long[] nids, Set<Long> of) {
        for (long nid : nids) {
            if (of.contains(nid)) {
                return true;
            }
        }
        return false;
    }
}
