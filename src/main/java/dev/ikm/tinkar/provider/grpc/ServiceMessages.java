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

/**
 * What the user reads about the service, in one place. Komet's own side of it is in kview's
 * {@code ServiceMessages}.
 */
final class ServiceMessages {

    static final String NOT_SAVED = "Changes not saved";
    static final String UNREACHABLE = "Unable to reach the IKE Service";
    static final String REJECTED = "The IKE Service rejected them";
    static final String FAILED = "The IKE Service had a problem";
    static final String NOT_SENT = "Unable to send them to the IKE Service";
    /** For Warnings and Errors, of changes that can be published again. */
    static final String LOST_UNLESS_PUBLISHED = "They will be lost if Komet closes before they are published.";
    /** The same, of changes the service would only reject again. */
    static final String LOST = "They will be lost when Komet closes.";

    static final String LOCAL_NOT_SENT = "Local data isn’t sent to the IKE Service";
    static final String LOCAL_LOST = "It will be lost when you close Komet.";
    static final String LOCAL_IN_FILE = "Only what’s saved in its file is kept when you close Komet.";

    /** In place of a reason that means nothing to the user. */
    static final String SERVICE_PROBLEM = "The IKE Service had a problem.";

    static final String RECONNECTED = "IKE Service reconnected";
    static final String PUBLISH_AGAIN = "Publish your changes again.";

    private ServiceMessages() {
    }
}
