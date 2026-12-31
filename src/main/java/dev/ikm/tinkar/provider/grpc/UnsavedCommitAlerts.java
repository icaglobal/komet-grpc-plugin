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
 * name, the reason and that the changes may be lost are in the second paragraph, for that list.
 */
final class UnsavedCommitAlerts {

    /** Whether the user has been told, in this session, that local data is not sent. */
    private static final AtomicBoolean LOCAL_REPORTED = new AtomicBoolean();
    /** The same for data saved in a file. */
    private static final AtomicBoolean SAVED_IN_FILE_REPORTED = new AtomicBoolean();

    private UnsavedCommitAlerts() {
    }

    /**
     * Reports a commit the service answered with an error.
     *
     * @param transactionName the commit's name
     * @param reason          the service's reason, as {@link ServerReasons} gives it
     */
    static void rejected(String transactionName, String reason) {
        CommitOutcomes.notSaved();
        if (ServerReasons.mayPass(reason)) {
            warn(ServiceMessages.NOT_SAVED, ServiceMessages.FAILED, transactionName, ServiceMessages.LOST_UNLESS_PUBLISHED);
        } else {
            warn(ServiceMessages.NOT_SAVED, ServiceMessages.REJECTED, transactionName, reason + "\n" + ServiceMessages.LOST);
        }
    }

    /**
     * Reports a commit the service did not answer.
     *
     * @param transactionName the commit's name
     */
    static void unanswered(String transactionName) {
        CommitOutcomes.notSaved();
        warn(ServiceMessages.NOT_SAVED, ServiceMessages.UNREACHABLE, transactionName, ServiceMessages.LOST_UNLESS_PUBLISHED);
    }

    /**
     * Reports a commit that could not be sent for a reason of its own, which the log has.
     *
     * @param transactionName the commit's name
     */
    static void notSent(String transactionName) {
        CommitOutcomes.notSaved();
        warn(ServiceMessages.NOT_SAVED, ServiceMessages.NOT_SENT, transactionName, ServiceMessages.LOST_UNLESS_PUBLISHED);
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
        warn(ServiceMessages.LOCAL_NOT_SENT,
                savedInFile ? ServiceMessages.LOCAL_IN_FILE : ServiceMessages.LOCAL_LOST, transactionName, null);
    }

    private static void warn(String title, String message, String transactionName, String more) {
        String details = "“" + transactionName + "”"
                + (more == null ? "" : ": " + more);
        AlertStreams.getRoot().dispatch(new AlertObject(title, message + "\n\n" + details,
                AlertType.WARNING, AlertCategory.COMMIT));
    }

    /** Starts a session in which nothing has been reported yet. */
    static void newSession() {
        LOCAL_REPORTED.set(false);
        SAVED_IN_FILE_REPORTED.set(false);
    }
}
