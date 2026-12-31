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
import dev.ikm.tinkar.common.id.PublicIdStringKey;
import dev.ikm.tinkar.common.id.PublicIds;
import dev.ikm.tinkar.common.util.broadcast.Broadcaster;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Says what became of each commit, on an alert stream of its own that is not shown to the user. Komet
 * reads it, on the committing thread and before the commit returns, to choose what to say of an edit:
 * its {@code CommitCheck} holds the same stream id and has to be kept in step.
 *
 * <p>Two more streams, whose ids Komet's {@code UnsentChanges} holds too, are about the commits that can
 * be published again: one tells Komet which there are, and that the service is back; on the other Komet
 * asks for them to be sent.
 */
final class CommitOutcomes {

    static final PublicIdStringKey<Broadcaster<AlertObject>> STREAM = new PublicIdStringKey<>(
            PublicIds.of("6c0e4f0e-5d0b-4b53-9b8e-2f4b7f0f7a51"), "commit outcomes");
    /**
     * Information: what the service does not have, in the description, as three parts separated by
     * semicolons: the nids of the stamps that can be published again and those of their components, each
     * separated by commas, then the name of the {@link Rest}. Success: the service is back, as the title
     * says.
     */
    static final PublicIdStringKey<Broadcaster<AlertObject>> UNSENT = new PublicIdStringKey<>(
            PublicIds.of("0f1c5a86-8a53-4d0e-9a51-6f3f1f0d2b64"), "unsent changes");
    /** Stamps to send again, in the description likewise; none to ask only which there are. */
    static final PublicIdStringKey<Broadcaster<AlertObject>> REQUESTS = new PublicIdStringKey<>(
            PublicIds.of("b7d7f1de-3c0b-4a4c-8a0c-51f0d6a9c7e2"), "send changes again");

    /** What there is besides the changes that can be published again. */
    enum Rest { NONE, SENDING, ONLY_IN_KOMET }

    /** The changes the service does not have. */
    record Unsent(Set<Long> stampNids, Set<Long> componentNids, Rest rest) {
    }

    private CommitOutcomes() {
    }

    /** The server accepted what it was sent. */
    static void saved() {
        dispatch("Saved by the service", AlertType.SUCCESS);
    }

    /** The commit did not reach the server, or was refused. */
    static void notSaved() {
        dispatch("Not saved by the service", AlertType.WARNING);
    }

    /** All or part of the commit was not meant for the server. */
    static void keptInKomet() {
        dispatch("Kept in Komet", AlertType.INFORMATION);
    }

    static void unsent(Unsent unsent) {
        AlertStreams.get(UNSENT).dispatch(new AlertObject("Changes to publish again",
                joined(unsent.stampNids()) + ";" + joined(unsent.componentNids()) + ";" + unsent.rest(),
                AlertType.INFORMATION, AlertCategory.COMMIT));
    }

    private static String joined(Set<Long> nids) {
        return nids.stream().map(String::valueOf).collect(Collectors.joining(","));
    }

    static void reconnected(String message) {
        AlertStreams.get(UNSENT).dispatch(new AlertObject(message, "", AlertType.SUCCESS, AlertCategory.COMMIT));
    }

    /** The stamps a request names. */
    static Set<Long> requested(AlertObject request) {
        return request.getAlertDescription().isEmpty() ? Set.of()
                : Arrays.stream(request.getAlertDescription().split(",")).map(Long::valueOf).collect(Collectors.toSet());
    }

    private static void dispatch(String title, AlertType type) {
        AlertStreams.get(STREAM).dispatch(new AlertObject(title, "", type, AlertCategory.COMMIT));
    }
}
