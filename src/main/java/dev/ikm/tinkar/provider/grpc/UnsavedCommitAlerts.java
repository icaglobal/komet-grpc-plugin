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

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Tells the user that a commit did not reach the server. It is still in this session's store, so the
 * edit looks saved, and is lost when Komet closes.
 *
 * <p>Alerts go to the root alert stream as {@link AlertCategory#COMMIT} warnings. Komet shows the title
 * and the first paragraph in the journal, and lists all of it under Warnings and Errors: the commit's
 * name and the reason are in the second paragraph, for that list.
 */
final class UnsavedCommitAlerts {

    private static final String NOT_SAVED = "Change not saved";

    /** Whether the user has been told, in this session, that local data is not sent. */
    private static final AtomicBoolean LOCAL_REPORTED = new AtomicBoolean();
    /** The same for data saved in a file. */
    private static final AtomicBoolean SAVED_IN_FILE_REPORTED = new AtomicBoolean();

    private UnsavedCommitAlerts() {
    }

    /**
     * Reports a commit the server answered with an error.
     *
     * @param transactionName the commit's name
     * @param reason          the server's reason, as {@link ServerReasons} gives it
     */
    static void rejected(String transactionName, String reason) {
        CommitOutcomes.notSaved();
        warn(NOT_SAVED, "The server rejected this change. It will be lost when you close Komet.",
                transactionName, reason);
    }

    /**
     * Reports a commit the server did not answer.
     *
     * @param transactionName the commit's name
     */
    static void unanswered(String transactionName) {
        CommitOutcomes.notSaved();
        warn(NOT_SAVED, "The server isn’t responding. Your change will be lost when you close Komet.",
                transactionName, null);
    }

    /**
     * Reports a commit that could not be sent for a reason of its own, which the log has.
     *
     * @param transactionName the commit's name
     */
    static void notSent(String transactionName) {
        CommitOutcomes.notSaved();
        warn(NOT_SAVED, "It couldn’t be sent to the server and will be lost when you close Komet.",
                transactionName, null);
    }

    /**
     * Reports, once a session for each kind, that a commit has data the server is not sent because its
     * module keeps it local.
     *
     * @param transactionName the first such commit's name
     * @param savedInFile     whether the data is saved in a file, rather than nowhere but in this session
     */
    static void keptLocal(String transactionName, boolean savedInFile) {
        CommitOutcomes.keptInKomet();
        if (!(savedInFile ? SAVED_IN_FILE_REPORTED : LOCAL_REPORTED).compareAndSet(false, true)) {
            return;
        }
        warn("Local data isn’t sent to the server", savedInFile
                ? "Only what’s saved in its file is kept when you close Komet."
                : "It will be lost when you close Komet.", transactionName, null);
    }

    private static void warn(String title, String message, String transactionName, String reason) {
        String details = "“" + transactionName + "”"
                + (reason == null ? "" : ": " + reason);
        AlertStreams.getRoot().dispatch(new AlertObject(title, message + "\n\n" + details,
                AlertType.WARNING, AlertCategory.COMMIT));
    }

    /** Starts a session in which nothing has been reported yet. */
    static void newSession() {
        LOCAL_REPORTED.set(false);
        SAVED_IN_FILE_REPORTED.set(false);
    }
}
