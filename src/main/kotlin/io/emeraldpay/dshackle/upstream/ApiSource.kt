/**
 * Copyright (c) 2020 EmeraldPay, Inc
 * Copyright (c) 2019 ETCDEV GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.emeraldpay.dshackle.upstream

import org.reactivestreams.Publisher
import java.util.concurrent.atomic.AtomicInteger

interface ApiSource : Publisher<Upstream> {

    fun resolve()

    /**
     * Must be called before actual use, it spins off control flow of the API Source
     */
    fun request(tries: Int)

    fun attempts(): AtomicInteger

    fun upstreamsMatchesResponse(): UpstreamsMatchesResponse?

    /**
     * Report that an upstream has failed. Used to skip other upstreams from the same provider.
     * Default implementation does nothing - override to enable provider-level failure tracking.
     */
    fun reportFailure(upstreamId: String) {}

    /**
     * Give back the per-second permits taken for an upstream when its call was not sent after all.
     */
    fun releasePermit(upstreamId: String) {}

    /**
     * An upstream was skipped only because it had no free per-second permit, without its height or methods checked.
     */
    fun skippedRateLimited(): Boolean = false

    /**
     * An upstream was skipped because it is paused or out of its daily budget, without its height or methods checked.
     */
    fun skippedPaused(): Boolean = false
}
