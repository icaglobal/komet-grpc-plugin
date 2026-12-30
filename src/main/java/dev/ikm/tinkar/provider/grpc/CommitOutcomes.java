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

/**
 * Says what became of each commit, on an alert stream of its own that is not shown to the user. Komet
 * reads it, on the committing thread and before the commit returns, to choose what to say of an edit:
 * its {@code CommitCheck} holds the same stream id and has to be kept in step.
 */
final class CommitOutcomes {

    static final PublicIdStringKey<Broadcaster<AlertObject>> STREAM = new PublicIdStringKey<>(
            PublicIds.of("6c0e4f0e-5d0b-4b53-9b8e-2f4b7f0f7a51"), "commit outcomes");

    private CommitOutcomes() {
    }

    /** The server accepted what it was sent. */
    static void saved() {
        dispatch("Saved on the server", AlertType.SUCCESS);
    }

    /** The commit did not reach the server, or was refused. */
    static void notSaved() {
        dispatch("Not saved on the server", AlertType.WARNING);
    }

    /** All or part of the commit was not meant for the server. */
    static void keptInKomet() {
        dispatch("Kept in Komet", AlertType.INFORMATION);
    }

    private static void dispatch(String title, AlertType type) {
        AlertStreams.get(STREAM).dispatch(new AlertObject(title, "", type, AlertCategory.COMMIT));
    }
}
