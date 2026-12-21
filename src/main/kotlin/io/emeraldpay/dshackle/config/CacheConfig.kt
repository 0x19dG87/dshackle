/**
 * Copyright (c) 2020 EmeraldPay, Inc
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
package io.emeraldpay.dshackle.config

class CacheConfig {

    var redis: Redis? = null
    var memory: Memory = Memory()

    class Memory(
        var blocks: Int = 64,
        var heights: Int = 512,
        var txs: Int = 125 * 32,
        // receipts are kept for this many blocks
        var receiptBlocks: Int = 6,
        // a receipt is cached only once its block is this deep under the head, 0 caches it right away
        var receiptMinDepth: Int = 6,
    )

    class Redis(
        var host: String = "127.0.0.1",
        var port: Int = 6379,
        var db: Int? = 0,
        var password: String? = null,
    )
}
